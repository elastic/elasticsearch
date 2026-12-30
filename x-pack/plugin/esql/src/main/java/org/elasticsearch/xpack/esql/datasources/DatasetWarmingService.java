/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.OnlinePrewarmingService;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.datasources.cache.CacheInsertionObserver;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.RecentUseHintStore;
import org.elasticsearch.xpack.esql.datasources.glob.FileLists;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.LongSupplier;

/**
 * Node-local background warmer for external ES|QL dataset listings, schemas, and columnar footers.
 * <p>
 * Drives the production {@link ExternalSourceResolver} and {@link FileSplitProvider} async paths on
 * {@code esql_external_io} under a stashed system {@link ThreadContext}, bounded by global warm
 * concurrency, pre-dispatch request/byte budgets, 50% cache fill headroom, storage-permit yielding,
 * and TTL guards. Triggered on:
 * <ul>
 *   <li>Node startup / recovery (MRU order from {@link RecentUseHintStore} with 0..5s jitter)</li>
 *   <li>First query use (via {@link OnlinePrewarmingService#prewarmResource} with cooldown)</li>
 *   <li>Dataset creation / re-enable (via {@link #clusterChanged} diffing usable datasets)</li>
 *   <li>Refreshed live listings for active MRU datasets (newly added versioned files only)</li>
 * </ul>
 */
public final class DatasetWarmingService extends AbstractLifecycleComponent implements ClusterStateListener {

    private static final Logger logger = LogManager.getLogger(DatasetWarmingService.class);

    static final String PREWARM_RESOURCE_TYPE = "esql_dataset";
    private static final long MIN_TTL_THRESHOLD_MS = 10_000L;
    private static final long STARTUP_JITTER_MAX_MS = 5_000L;
    private static final double MAX_CACHE_FILL_RATIO = 0.5;
    private static final int MAX_SEEN_FILES_PER_LISTING = 4096;
    private static final int MAX_COOLDOWN_TRACKED_KEYS = 256;
    private static final int MAX_CONSECUTIVE_ERRORS = 3;

    static final long DEFAULT_ACTIVE_RECENCY_WINDOW_MS = TimeValue.timeValueMinutes(30).millis();

    @FunctionalInterface
    interface PollScheduler {
        Scheduler.ScheduledCancellable schedule(TimeValue delay, Runnable command);
    }

    private final Settings settings;
    private final ClusterService clusterService;
    private final ThreadPool threadPool;
    private final DataSourceModule dataSourceModule;
    private final ExternalSourceCacheService cacheService;
    private final DatasetListingService listingService;
    private final OnlinePrewarmingService onlinePrewarmingService;
    private final RecentUseHintStore hintStore;
    private final CircuitBreaker requestBreaker;
    private final FileSplitProvider splitProvider;
    private final Executor externalIoExecutor;
    private final int maxConcurrentWarms;
    private final LongSupplier jitterMillisSupplier;
    private final LongSupplier clockMillis;
    private final PollScheduler pollScheduler;
    private final long activeRecencyWindowMs;

    private final AtomicBoolean enabled = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean startupScheduled = new AtomicBoolean();
    private final AtomicLong lastWarmDurationMs = new AtomicLong();
    private final Object queueLock = new Object();
    private final Object pollLock = new Object();
    private int inFlightWarms;
    private volatile long pollIntervalMs;
    private long pollGeneration;
    private volatile long maxWarmBytesForTests = -1L;
    @Nullable
    private volatile Consumer<String> resolveTargetHookForTests;
    @Nullable
    private volatile Consumer<String> beforeFooterDispatchHookForTests;
    @Nullable
    private volatile Runnable onListingRefreshHandledForTests;
    @Nullable
    private volatile Runnable onBatchDrainCompleteForTests;

    private final ConcurrentHashMap<String, WarmRun> activeTargets = new ConcurrentHashMap<>();
    private final Deque<PendingWarmStart> pendingWarmStarts = new ArrayDeque<>();
    private final Map<String, Long> cooldownTimestamps = Collections.synchronizedMap(new LinkedHashMap<>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
            return size() > MAX_COOLDOWN_TRACKED_KEYS;
        }
    });
    private final Map<String, Long> lastWarmOrListTimestamps = Collections.synchronizedMap(new LinkedHashMap<>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
            return size() > MAX_COOLDOWN_TRACKED_KEYS;
        }
    });
    private final Map<ListingCacheKey, ListingSnapshot> seenFilesByListingKey = Collections.synchronizedMap(
        new LinkedHashMap<>(RecentUseHintStore.MAX_ENTRIES, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<ListingCacheKey, ListingSnapshot> eldest) {
                return size() > RecentUseHintStore.MAX_ENTRIES;
            }
        }
    );

    @Nullable
    private volatile Scheduler.ScheduledCancellable scheduledStartup;
    @Nullable
    private Scheduler.ScheduledCancellable scheduledPoll;

    public DatasetWarmingService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DataSourceModule dataSourceModule,
        ExternalSourceCacheService cacheService,
        DatasetListingService listingService,
        OnlinePrewarmingService onlinePrewarmingService,
        RecentUseHintStore hintStore,
        CircuitBreaker requestBreaker,
        BlockFactory warmingBlockFactory,
        String externalIoPoolName
    ) {
        this(
            settings,
            clusterService,
            threadPool,
            dataSourceModule,
            cacheService,
            listingService,
            onlinePrewarmingService,
            hintStore,
            requestBreaker,
            warmingBlockFactory,
            externalIoPoolName,
            () -> Randomness.get().nextInt((int) STARTUP_JITTER_MAX_MS + 1),
            System::currentTimeMillis
        );
    }

    DatasetWarmingService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DataSourceModule dataSourceModule,
        ExternalSourceCacheService cacheService,
        DatasetListingService listingService,
        OnlinePrewarmingService onlinePrewarmingService,
        RecentUseHintStore hintStore,
        CircuitBreaker requestBreaker,
        BlockFactory warmingBlockFactory,
        String externalIoPoolName,
        LongSupplier jitterMillisSupplier,
        LongSupplier clockMillis
    ) {
        this(
            settings,
            clusterService,
            threadPool,
            dataSourceModule,
            cacheService,
            listingService,
            onlinePrewarmingService,
            hintStore,
            requestBreaker,
            warmingBlockFactory,
            externalIoPoolName,
            jitterMillisSupplier,
            clockMillis,
            null,
            DEFAULT_ACTIVE_RECENCY_WINDOW_MS
        );
    }

    DatasetWarmingService(
        Settings settings,
        ClusterService clusterService,
        ThreadPool threadPool,
        DataSourceModule dataSourceModule,
        ExternalSourceCacheService cacheService,
        DatasetListingService listingService,
        OnlinePrewarmingService onlinePrewarmingService,
        RecentUseHintStore hintStore,
        CircuitBreaker requestBreaker,
        BlockFactory warmingBlockFactory,
        String externalIoPoolName,
        LongSupplier jitterMillisSupplier,
        LongSupplier clockMillis,
        @Nullable PollScheduler pollScheduler,
        long activeRecencyWindowMs
    ) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.clusterService = Objects.requireNonNull(clusterService, "clusterService");
        this.threadPool = Objects.requireNonNull(threadPool, "threadPool");
        this.dataSourceModule = Objects.requireNonNull(dataSourceModule, "dataSourceModule");
        this.cacheService = Objects.requireNonNull(cacheService, "cacheService");
        this.listingService = Objects.requireNonNull(listingService, "listingService");
        this.onlinePrewarmingService = Objects.requireNonNull(onlinePrewarmingService, "onlinePrewarmingService");
        this.hintStore = Objects.requireNonNull(hintStore, "hintStore");
        this.requestBreaker = Objects.requireNonNull(requestBreaker, "requestBreaker");
        this.externalIoExecutor = threadPool.executor(externalIoPoolName);
        this.maxConcurrentWarms = Math.min(2, Math.max(1, ExternalSourceSettings.externalIoThreads(settings) / 4));
        this.jitterMillisSupplier = Objects.requireNonNull(jitterMillisSupplier, "jitterMillisSupplier");
        this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
        this.pollScheduler = pollScheduler != null
            ? pollScheduler
            : (delay, command) -> threadPool.schedule(command, delay, threadPool.executor(ThreadPool.Names.GENERIC));
        this.activeRecencyWindowMs = Math.max(0L, activeRecencyWindowMs);
        this.splitProvider = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            dataSourceModule.codecRegistry(),
            dataSourceModule.storageProviderRegistry(),
            dataSourceModule.formatReaderRegistry(),
            settings,
            externalIoExecutor,
            listingService,
            null,
            warmingBlockFactory
        );
        this.enabled.set(ExternalSourceCacheSettings.WARMING_ENABLED.get(settings));
        this.pollIntervalMs = Math.max(0L, ExternalSourceCacheSettings.WARMING_POLL_INTERVAL.get(settings).millis());
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceCacheSettings.WARMING_ENABLED, this::onEnabledChanged);
        clusterService.getClusterSettings()
            .initializeAndWatchIfRegistered(ExternalSourceCacheSettings.WARMING_POLL_INTERVAL, this::onPollIntervalChanged);
    }

    @Override
    protected void doStart() {
        started.set(true);
        clusterService.addListener(this);
        listingService.setListingRefreshObserver(this::onListingRefreshed);
        cacheService.setEnabledChangeObserver(this::onCacheEnabledChanged);
        reschedulePoll();
    }

    @Override
    protected void doStop() {
        closed.set(true);
        cacheService.setEnabledChangeObserver(null);
        listingService.setListingRefreshObserver(null);
        clusterService.removeListener(this);
        cancelAllInFlight(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
    }

    @Override
    protected void doClose() {
        IOUtils.closeWhileHandlingException(hintStore);
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        if (closed.get()) {
            return;
        }
        ClusterState state = event.state();
        if (isRecovered(state) == false) {
            return;
        }
        scheduleStartupMruIfNeeded();
        // Cancel any in-flight warming for datasets that were closed or deleted in their owning project.
        for (Map.Entry<String, WarmRun> entry : activeTargets.entrySet()) {
            WarmRun run = entry.getValue();
            if (run.datasetName != null) {
                ProjectMetadata project = state.metadata().getProject(run.projectId);
                DatasetMetadata datasets = project == null ? DatasetMetadata.EMPTY : DatasetMetadata.get(project);
                DataSourceMetadata dataSources = project == null ? DataSourceMetadata.EMPTY : DataSourceMetadata.get(project);
                if (datasets.get(run.datasetName) == null || DatasetRewriter.isClosed(run.datasetName, datasets, dataSources)) {
                    run.cancel(DataSourceUsageAccumulator.WARMING_ABORT_DATASET_CLOSED);
                }
            }
        }

        // Clear cooldown when a dataset stops being usable and trigger warming on creation or re-enable on a recovered cluster.
        ClusterState prevState = event.previousState();
        if (started.get() && prevState != null && isRecovered(prevState)) {
            Set<ProjectId> projectIds = new HashSet<>(state.metadata().projects().keySet());
            projectIds.addAll(prevState.metadata().projects().keySet());
            for (ProjectId projectId : projectIds) {
                ProjectMetadata project = state.metadata().getProject(projectId);
                ProjectMetadata prevProject = prevState.metadata().getProject(projectId);
                if (prevProject == project) {
                    continue;
                }
                DatasetMetadata datasets = project == null ? DatasetMetadata.EMPTY : DatasetMetadata.get(project);
                DataSourceMetadata dataSources = project == null ? DataSourceMetadata.EMPTY : DataSourceMetadata.get(project);
                DatasetMetadata prevDatasets = prevProject == null ? DatasetMetadata.EMPTY : DatasetMetadata.get(prevProject);
                DataSourceMetadata prevDataSources = prevProject == null ? DataSourceMetadata.EMPTY : DataSourceMetadata.get(prevProject);
                if (prevDatasets == datasets && prevDataSources == dataSources) {
                    continue;
                }
                for (Dataset prevDataset : prevDatasets.datasets().values()) {
                    String prevName = prevDataset.name();
                    if (isUsableDataset(prevName, prevDatasets, prevDataSources)
                        && isUsableDataset(prevName, datasets, dataSources) == false) {
                        cooldownTimestamps.remove(WarmTarget.forDataset(projectId, prevName).targetId());
                    }
                }
                if (isEnabled() && datasets.datasets().isEmpty() == false) {
                    for (Dataset dataset : datasets.datasets().values()) {
                        String name = dataset.name();
                        if (isUsableDataset(name, datasets, dataSources) && isUsableDataset(name, prevDatasets, prevDataSources) == false) {
                            triggerPrewarm(WarmTarget.forDataset(projectId, name), true);
                        }
                    }
                }
            }
        }
    }

    private static boolean isUsableDataset(String name, DatasetMetadata datasets, DataSourceMetadata dataSources) {
        Dataset dataset = datasets.get(name);
        if (dataset == null || dataset.enabled() == false) {
            return false;
        }
        DataSource parent = dataSources.get(dataset.dataSource().getName());
        return parent != null && parent.enabled();
    }

    /** Returns {@code true} when feature flag, federation, dynamic setting, and external cache are all enabled. */
    public boolean isEnabled() {
        return closed.get() == false
            && ExternalSourceCacheSettings.WARMING_FEATURE_FLAG.isEnabled()
            && Federation.isAvailable(settings)
            && enabled.get()
            && cacheService.isEnabled();
    }

    /** Records query access to a declared dataset in {@link ProjectId#DEFAULT} and triggers first-use warming if cooldown elapsed. */
    public void onQueryUseDataset(String datasetName, @Nullable String formatHint) {
        onQueryUseDataset(ProjectId.DEFAULT, datasetName, formatHint);
    }

    /** Records query access to a declared dataset in {@code projectId} and triggers first-use warming if cooldown elapsed. */
    public void onQueryUseDataset(ProjectId projectId, String datasetName, @Nullable String formatHint) {
        if (started.get() == false || isEnabled() == false || datasetName == null || datasetName.isBlank()) {
            return;
        }
        ProjectId owner = projectId == null ? ProjectId.DEFAULT : projectId;
        hintStore.recordDataset(owner, datasetName, formatHint);
        triggerPrewarm(WarmTarget.forDataset(owner, datasetName));
    }

    /** Records query access to an inline/ad-hoc URI in {@link ProjectId#DEFAULT} and triggers first-use warming if cooldown elapsed. */
    public void onQueryUseUri(
        @Nullable String dataSource,
        String rawUri,
        @Nullable Map<String, Object> config,
        @Nullable String formatHint
    ) {
        onQueryUseUri(ProjectId.DEFAULT, dataSource, rawUri, config, formatHint);
    }

    /** Records query access to an inline/ad-hoc URI in {@code projectId} and triggers first-use warming if cooldown elapsed. */
    public void onQueryUseUri(
        ProjectId projectId,
        @Nullable String dataSource,
        String rawUri,
        @Nullable Map<String, Object> config,
        @Nullable String formatHint
    ) {
        if (started.get() == false || isEnabled() == false || rawUri == null || rawUri.isBlank()) {
            return;
        }
        ProjectId owner = projectId == null ? ProjectId.DEFAULT : projectId;
        if (hintStore.recordUri(owner, dataSource, rawUri, config, formatHint) == false) {
            return;
        }
        triggerPrewarm(WarmTarget.forUri(owner, dataSource, rawUri, config));
    }

    private void onEnabledChanged(boolean newEnabled) {
        boolean prev = enabled.getAndSet(newEnabled);
        if (newEnabled == false) {
            cancelAllInFlight(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
        } else if (prev == false && started.get()) {
            if (isRecovered(clusterService.state())) {
                startupScheduled.set(false);
                scheduleStartupMruIfNeeded();
            }
            reschedulePoll();
        }
    }

    private void onCacheEnabledChanged(boolean cacheEnabled) {
        if (cacheEnabled == false) {
            cancelAllInFlight(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
        } else if (started.get()) {
            reschedulePoll();
        }
    }

    private void onPollIntervalChanged(TimeValue newInterval) {
        long nextIntervalMs = newInterval == null ? 0L : Math.max(0L, newInterval.millis());
        this.pollIntervalMs = nextIntervalMs;
        reschedulePoll();
        if (nextIntervalMs <= 0L) {
            cancelInvalidPollRuns();
        }
    }

    private boolean isPollGenerationValid(long expectedGeneration) {
        synchronized (pollLock) {
            return expectedGeneration == pollGeneration && started.get() && isEnabled() && pollIntervalMs > 0L;
        }
    }

    private void reschedulePoll() {
        synchronized (pollLock) {
            cancelScheduledPollLocked();
            long delayMs = pollIntervalMs;
            if (started.get() == false || isEnabled() == false || delayMs <= 0L) {
                return;
            }
            long generation = ++pollGeneration;
            try {
                scheduledPoll = pollScheduler.schedule(TimeValue.timeValueMillis(delayMs), () -> onPollTick(generation));
            } catch (EsRejectedExecutionException e) {
                logger.debug("skipping external dataset warming poll scheduling; scheduler rejected execution", e);
            }
        }
    }

    private void cancelScheduledPollLocked() {
        pollGeneration++;
        Scheduler.ScheduledCancellable pending = scheduledPoll;
        scheduledPoll = null;
        if (pending != null) {
            pending.cancel();
        }
    }

    private void onPollTick(long expectedGeneration) {
        synchronized (pollLock) {
            if (expectedGeneration != pollGeneration || started.get() == false || isEnabled() == false || pollIntervalMs <= 0L) {
                return;
            }
            scheduledPoll = null;
        }
        if (executeOnIoPool(() -> {
            try {
                if (isPollGenerationValid(expectedGeneration) == false) {
                    return;
                }
                runPollCycle(expectedGeneration);
            } finally {
                reschedulePollIfSameGeneration(expectedGeneration);
            }
        }) == false) {
            reschedulePollIfSameGeneration(expectedGeneration);
        }
    }

    private void reschedulePollIfSameGeneration(long expectedGeneration) {
        synchronized (pollLock) {
            long delayMs = pollIntervalMs;
            if (expectedGeneration == pollGeneration && scheduledPoll == null && started.get() && isEnabled() && delayMs > 0L) {
                try {
                    scheduledPoll = pollScheduler.schedule(TimeValue.timeValueMillis(delayMs), () -> onPollTick(expectedGeneration));
                } catch (EsRejectedExecutionException e) {
                    logger.debug("skipping external dataset warming poll rescheduling; scheduler rejected execution", e);
                }
            }
        }
    }

    private void runPollCycle(long pollGeneration) {
        if (isPollGenerationValid(pollGeneration) == false || isRecovered(clusterService.state()) == false) {
            return;
        }
        List<RecentUseHintStore.HintEntry> entries = hintStore.entries();
        if (entries.isEmpty()) {
            return;
        }
        long now = clockMillis.getAsLong();
        long listingTtlMs = ExternalSourceCacheSettings.LISTING_TTL.get(settings).millis();
        List<WarmTarget> eligible = new ArrayList<>();
        for (RecentUseHintStore.HintEntry entry : entries) {
            if (now - entry.lastUsedEpochMs() > activeRecencyWindowMs) {
                continue;
            }
            WarmTarget target = WarmTarget.fromHint(entry);
            String targetId = target.targetId();
            if (activeTargets.containsKey(targetId)) {
                continue;
            }
            Long lastAt = lastWarmOrListTimestamps.get(targetId);
            if (lastAt != null && now - lastAt < listingTtlMs) {
                continue;
            }
            eligible.add(target);
        }
        if (eligible.isEmpty()) {
            return;
        }
        long ttlMs = minListingAndFooterTtlMs();
        if (checkTtlEligible(ttlMs) == false) {
            recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
            return;
        }
        if (isCacheAtOrAboveFillCeiling() || permitsLow()) {
            recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
            return;
        }
        WarmBudget budget = newWarmBudget();
        scheduleTtlHalfTimer(budget, ttlMs);
        drainTargetsSequentially(eligible, 0, budget, true, () -> isPollGenerationValid(pollGeneration));
    }

    private void triggerPrewarm(WarmTarget target) {
        triggerPrewarm(target, false);
    }

    private void triggerPrewarm(WarmTarget target, boolean bypassCooldown) {
        if (isEnabled() == false) {
            return;
        }
        long now = clockMillis.getAsLong();
        long cooldownMs = Math.max(MIN_TTL_THRESHOLD_MS, minListingAndFooterTtlMs());
        String targetId = target.targetId();
        synchronized (cooldownTimestamps) {
            if (bypassCooldown == false) {
                Long last = cooldownTimestamps.get(targetId);
                if (last != null && now - last < cooldownMs) {
                    return;
                }
            }
            cooldownTimestamps.put(targetId, now);
        }
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().markAsSystemContext();
            onlinePrewarmingService.prewarmResource(PREWARM_RESOURCE_TYPE, targetId, () -> enqueueSingleTargetWarm(target));
        } catch (RuntimeException e) {
            logger.debug(() -> "failed to trigger online prewarm for [" + targetId + "]", e);
        }
    }

    private void scheduleStartupMruIfNeeded() {
        if (started.get() == false || isEnabled() == false) {
            return;
        }
        if (startupScheduled.compareAndSet(false, true) == false) {
            return;
        }
        long jitterMs = Math.max(0L, jitterMillisSupplier.getAsLong());
        Runnable task = () -> {
            if (isEnabled() == false) {
                return;
            }
            runStartupMruBatch();
        };
        if (jitterMs == 0L) {
            executeOnIoPool(task);
        } else {
            try {
                scheduledStartup = threadPool.schedule(
                    () -> executeOnIoPool(task),
                    TimeValue.timeValueMillis(jitterMs),
                    threadPool.executor(ThreadPool.Names.GENERIC)
                );
            } catch (EsRejectedExecutionException e) {
                logger.debug("skipping startup external dataset warming; scheduler rejected execution", e);
            }
        }
    }

    private void runStartupMruBatch() {
        if (isEnabled() == false) {
            return;
        }
        List<RecentUseHintStore.HintEntry> entries = hintStore.entries();
        if (entries.isEmpty()) {
            return;
        }
        if (checkTtlEligible(minListingAndFooterTtlMs()) == false) {
            recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
            return;
        }
        WarmBudget budget = newWarmBudget();
        scheduleTtlHalfTimer(budget, minListingAndFooterTtlMs());
        List<WarmTarget> targets = new ArrayList<>(entries.size());
        for (RecentUseHintStore.HintEntry entry : entries) {
            targets.add(WarmTarget.fromHint(entry));
        }
        drainTargetsSequentially(targets, 0, budget, false, () -> true);
    }

    private void drainTargetsSequentially(
        List<WarmTarget> targets,
        int index,
        WarmBudget budget,
        boolean diffOnly,
        BooleanSupplier batchValid
    ) {
        if (index >= targets.size() || isEnabled() == false || budget.isStopped() || batchValid.getAsBoolean() == false) {
            budget.cancelTtlTimer();
            notifyBatchDrainCompleteForTests();
            return;
        }
        if (isCacheAtOrAboveFillCeiling() || permitsLow()) {
            budget.cancelTtlTimer();
            recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
            return;
        }
        WarmTarget target = targets.get(index);
        warmTargetAsync(
            target,
            budget,
            ActionListener.wrap(
                ignored -> executeOnIoPool(() -> drainTargetsSequentially(targets, index + 1, budget, diffOnly, batchValid)),
                e -> executeOnIoPool(() -> drainTargetsSequentially(targets, index + 1, budget, diffOnly, batchValid))
            ),
            diffOnly,
            batchValid
        );
    }

    private void enqueueSingleTargetWarm(WarmTarget target) {
        if (isEnabled() == false) {
            return;
        }
        executeOnIoPool(() -> {
            if (isEnabled() == false) {
                return;
            }
            long ttlMs = minListingAndFooterTtlMs();
            if (checkTtlEligible(ttlMs) == false) {
                recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
                return;
            }
            WarmBudget budget = newWarmBudget();
            scheduleTtlHalfTimer(budget, ttlMs);
            warmTargetAsync(
                target,
                budget,
                ActionListener.wrap(ignored -> budget.cancelTtlTimer(), e -> budget.cancelTtlTimer()),
                false,
                () -> true
            );
        });
    }

    private void onListingRefreshed(DatasetListingService.RefreshedListing refreshed) {
        if (started.get() == false || isEnabled() == false) {
            return;
        }
        String datasetName = extractDatasetName(refreshed.config());
        String targetId;
        if (datasetName != null) {
            if (hintStore.containsDataset(datasetName) == false) {
                return;
            }
            targetId = "dataset:" + datasetName;
        } else {
            if (hintStore.containsUri(null, refreshed.path(), refreshed.config()) == false) {
                return;
            }
            targetId = WarmTarget.forUri(null, refreshed.path(), refreshed.config()).targetId();
        }
        FileList listing = refreshed.listing();
        if (listing == null || listing.isResolved() == false || listing.isEmpty()) {
            return;
        }
        if (activeTargets.containsKey(targetId)) {
            notifyListingRefreshHandledForTests();
            return;
        }
        lastWarmOrListTimestamps.put(targetId, clockMillis.getAsLong());
        executeOnIoPool(() -> {
            try {
                if (isEnabled() == false || activeTargets.containsKey(targetId)) {
                    return;
                }
                ListingSnapshot currentSnapshot = snapshotFiles(listing);
                ListingSnapshot previousSnapshot;
                synchronized (seenFilesByListingKey) {
                    if (activeTargets.containsKey(targetId)) {
                        return;
                    }
                    previousSnapshot = seenFilesByListingKey.get(refreshed.listingKey());
                    if (previousSnapshot == null) {
                        seenFilesByListingKey.put(refreshed.listingKey(), currentSnapshot);
                        return;
                    }
                }
                int[] newIndices = findNewVersionedIndices(listing, previousSnapshot, refreshed.config());
                if (newIndices.length == 0) {
                    return;
                }
                if (checkTtlEligible(footerCacheTtlMs()) == false) {
                    recordAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
                    return;
                }
                warmDiffFilesAsync(
                    targetId,
                    datasetName,
                    refreshed.path(),
                    refreshed.config(),
                    listing,
                    newIndices,
                    () -> publishListingSnapshot(currentSnapshot, List.of(refreshed.listingKey()))
                );
            } finally {
                notifyListingRefreshHandledForTests();
            }
        });
    }

    private void notifyListingRefreshHandledForTests() {
        Runnable hook = onListingRefreshHandledForTests;
        if (hook != null) {
            hook.run();
        }
    }

    private void notifyBatchDrainCompleteForTests() {
        Runnable hook = onBatchDrainCompleteForTests;
        if (hook != null) {
            hook.run();
        }
    }

    private void warmDiffFilesAsync(
        String targetId,
        @Nullable String datasetName,
        String path,
        Map<String, Object> config,
        FileList listing,
        int[] newIndices,
        Runnable onWarmSuccess
    ) {
        if (isEnabled() == false) {
            return;
        }
        long ttlMs = footerCacheTtlMs();
        WarmBudget budget = newWarmBudget();
        scheduleTtlHalfTimer(budget, ttlMs);
        WarmRun run = new WarmRun(
            targetId,
            ProjectId.DEFAULT,
            datasetName,
            budget,
            ttlMs,
            ActionListener.wrap(ignored -> budget.cancelTtlTimer(), e -> budget.cancelTtlTimer())
        );
        if (registerActiveRun(targetId, run) == false) {
            budget.cancelTtlTimer();
            return;
        }
        enqueueOrStartRun(run, () -> {
            if (run.cancelledSupplier.getAsBoolean()) {
                run.finish(null);
                return;
            }
            FileList subset = FileLists.subset(listing, newIndices);
            String sourceType = FormatNameResolver.resolveReader(
                config,
                subset.path(0).objectName(),
                dataSourceModule.formatReaderRegistry()
            ).formatName();
            SourceMetadata sourceMeta = new SimpleSourceMetadata(List.of(), sourceType, path, null, null, Map.of(), config);
            run.inPhase2.set(true);
            runSplitDiscoveryWarm(run, sourceMeta, subset, config, onWarmSuccess);
        });
    }

    private boolean registerActiveRun(String targetId, WarmRun run) {
        while (true) {
            WarmRun existing = activeTargets.putIfAbsent(targetId, run);
            if (existing == null) {
                return true;
            }
            if (existing.cancelled.get() == false) {
                return false;
            }
            if (activeTargets.replace(targetId, existing, run)) {
                return true;
            }
        }
    }

    private void warmTargetAsync(
        WarmTarget target,
        WarmBudget budget,
        ActionListener<Void> listener,
        boolean diffOnly,
        BooleanSupplier batchValid
    ) {
        if (isEnabled() == false || batchValid.getAsBoolean() == false) {
            listener.onResponse(null);
            return;
        }
        String targetId = target.targetId();
        String datasetName = target.kind() == RecentUseHintStore.Kind.DATASET ? target.dataset() : null;
        WarmRun run = new WarmRun(targetId, target.projectId(), datasetName, budget, minListingAndFooterTtlMs(), listener, batchValid);
        if (registerActiveRun(targetId, run) == false) {
            listener.onResponse(null);
            return;
        }
        enqueueOrStartRun(run, () -> {
            if (run.cancelled.get()) {
                run.finish(null);
                return;
            }
            if (isEnabled() == false || run.batchValid.getAsBoolean() == false) {
                run.budget.stop();
                run.cancel(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
                run.finish(null);
                return;
            }
            ResolvedTarget resolvedTarget = resolveTargetFromClusterState(target);
            if (resolvedTarget == null) {
                run.finish(null);
                return;
            }
            if (resolvedTarget.closed()) {
                run.recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_DATASET_CLOSED);
                run.finish(null);
                return;
            }
            if (run.cancelledSupplier.getAsBoolean()) {
                run.finish(null);
                return;
            }
            ExternalSourceSpec spec = new ExternalSourceSpec(resolvedTarget.path(), resolvedTarget.config());
            Map<String, DatasetMapping> declaredMappings = resolvedTarget.declaredMapping() == null
                ? null
                : Map.of(resolvedTarget.path(), resolvedTarget.declaredMapping());

            runWithContextAndCancelHooks(run, () -> {
                ExternalSourceResolver resolver = new ExternalSourceResolver(
                    run.runExecutor,
                    dataSourceModule,
                    settings,
                    cacheService,
                    run.cancelledSupplier,
                    maxConcurrentWarms,
                    threadPool.getThreadContext(),
                    listingService::maxDiscoveredFiles,
                    listingService::maxGlobExpansion,
                    listingService::maxListedObjects,
                    listingService::maxDirectoryListings,
                    listingService
                );
                resolver.leaderFailureAsCancellation(true);
                resolver.forceUnboundedListing(true);
                resolver.planning(run.reservation);
                resolver.resolve(List.of(spec), null, declaredMappings, Set.of(), Set.of(), null, false, ActionListener.wrap(resolution -> {
                    try {
                        long[] phase1 = run.reservation.planningIo().snapshotAndReset();
                        run.addRunIo(phase1[0], phase1[1]);
                        budget.recordCompletedIo(phase1[0], phase1[1]);

                        ExternalSourceResolution.ResolvedSource source = resolution.resolvedSource(spec);
                        if (source == null || source.fileList() == null || source.fileList().isResolved() == false) {
                            run.finish(null);
                            return;
                        }
                        ListingSnapshot currentSnapshot = null;
                        List<ListingCacheKey> usedListings = List.of();
                        if (DatasetDiscovery.shared(source.fileList()).schemaListingIsComplete()) {
                            currentSnapshot = snapshotFiles(source.fileList());
                            usedListings = List.copyOf(resolver.usedListings());
                        }
                        ListingSnapshot previousSnapshot = readPreviousListingSnapshot(usedListings);
                        Consumer<String> beforeFooterDispatchHook = beforeFooterDispatchHookForTests;
                        if (beforeFooterDispatchHook != null) {
                            beforeFooterDispatchHook.accept(targetId);
                        }
                        if (run.cancelledSupplier.getAsBoolean()) {
                            run.finish(null);
                            return;
                        }
                        if (budget.isStopped()
                            || budget.wouldExceed(run.reservation.planningIo())
                            || isCacheAtOrAboveFillCeiling()
                            || permitsLow()) {
                            budget.stop();
                            run.recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
                            run.finish(null);
                            return;
                        }
                        if (source.fileList().isEmpty()) {
                            publishListingSnapshot(currentSnapshot, usedListings);
                            lastWarmOrListTimestamps.put(targetId, clockMillis.getAsLong());
                            run.finish(null);
                            return;
                        }
                        Map<String, Object> splitConfig = source.metadata().config() != null
                            ? source.metadata().config()
                            : resolvedTarget.config();
                        int[] indices = diffOnly && previousSnapshot != null
                            ? findNewVersionedIndices(source.fileList(), previousSnapshot, splitConfig)
                            : selectNewestRangeAwareIndices(
                                source.fileList(),
                                splitConfig,
                                ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.get(settings)
                            );
                        if (run.cancelledSupplier.getAsBoolean()) {
                            run.finish(null);
                            return;
                        }
                        if (indices.length == 0) {
                            publishListingSnapshot(currentSnapshot, usedListings);
                            lastWarmOrListTimestamps.put(targetId, clockMillis.getAsLong());
                            run.finish(null);
                            return;
                        }
                        FileList subset = FileLists.subset(source.fileList(), indices);
                        run.inPhase2.set(true);
                        ListingSnapshot snapshotToCommit = currentSnapshot;
                        List<ListingCacheKey> keysToCommit = usedListings;
                        runSplitDiscoveryWarm(run, source.metadata(), subset, splitConfig, () -> {
                            if (run.cancelled.get() == false && budget.isStopped() == false) {
                                publishListingSnapshot(snapshotToCommit, keysToCommit);
                                lastWarmOrListTimestamps.put(targetId, clockMillis.getAsLong());
                            }
                        });
                    } catch (Throwable t) {
                        run.finish(t);
                        if (t instanceof Error err) {
                            throw err;
                        }
                    }
                }, run::finish));
            });
        });
    }

    @Nullable
    private ListingSnapshot readPreviousListingSnapshot(List<ListingCacheKey> usedListings) {
        if (usedListings.isEmpty()) {
            return null;
        }
        synchronized (seenFilesByListingKey) {
            for (ListingCacheKey key : usedListings) {
                ListingSnapshot existing = seenFilesByListingKey.get(key);
                if (existing != null) {
                    return existing;
                }
            }
        }
        return null;
    }

    private void publishListingSnapshot(@Nullable ListingSnapshot snapshot, List<ListingCacheKey> usedListings) {
        if (snapshot == null || usedListings.isEmpty()) {
            return;
        }
        synchronized (seenFilesByListingKey) {
            for (ListingCacheKey key : usedListings) {
                seenFilesByListingKey.put(key, snapshot);
            }
        }
    }

    private void runSplitDiscoveryWarm(WarmRun run, SourceMetadata sourceMetadata, FileList subset, Map<String, Object> config) {
        runSplitDiscoveryWarm(run, sourceMetadata, subset, config, () -> {});
    }

    private void runSplitDiscoveryWarm(
        WarmRun run,
        SourceMetadata sourceMetadata,
        FileList subset,
        Map<String, Object> config,
        Runnable onWarmSuccess
    ) {
        runWithContextAndCancelHooks(run, () -> {
            SplitDiscoveryContext context = new SplitDiscoveryContext(
                sourceMetadata,
                subset,
                Map.of(),
                config,
                null,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                run.cancelledSupplier,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                FormatReader.NO_LIMIT,
                null,
                0,
                TransportVersion.current(),
                false,
                null,
                false,
                false,
                List.of()
            );
            splitProvider.discoverSplitsForWarmAsync(context, run.runExecutor, run.warmingGate, ActionListener.wrap(ignored -> {
                try {
                    if (run.cancelled.get() == false && run.abortRecorded.get() == false) {
                        onWarmSuccess.run();
                    }
                } finally {
                    run.finish(null);
                }
            }, run::finish));
        });
    }

    private void enqueueOrStartRun(WarmRun run, Runnable starter) {
        boolean startNow = false;
        synchronized (queueLock) {
            if (inFlightWarms < maxConcurrentWarms) {
                inFlightWarms++;
                run.permitAcquired.set(true);
                startNow = true;
            } else {
                pendingWarmStarts.addLast(new PendingWarmStart(run, starter));
            }
        }
        if (startNow) {
            startRunSafely(run, starter);
        }
    }

    private void startRunSafely(WarmRun run, Runnable starter) {
        try {
            if (run.cancelled.get() || isEnabled() == false) {
                run.finish(null);
                return;
            }
            starter.run();
        } catch (Throwable t) {
            run.finish(t);
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private void releaseWarmPermit(WarmRun run) {
        if (run.permitAcquired.compareAndSet(true, false)) {
            synchronized (queueLock) {
                inFlightWarms = Math.max(0, inFlightWarms - 1);
            }
            drainPendingWarms();
        }
    }

    private void drainPendingWarms() {
        List<WarmRun> cancelledRuns = null;
        List<PendingWarmStart> readyRuns = null;
        synchronized (queueLock) {
            while (pendingWarmStarts.isEmpty() == false) {
                PendingWarmStart next = pendingWarmStarts.peekFirst();
                if (next.run.cancelled.get() || next.run.finished.get()) {
                    pendingWarmStarts.removeFirst();
                    if (cancelledRuns == null) {
                        cancelledRuns = new ArrayList<>();
                    }
                    cancelledRuns.add(next.run);
                    continue;
                }
                if (inFlightWarms >= maxConcurrentWarms) {
                    break;
                }
                pendingWarmStarts.removeFirst();
                inFlightWarms++;
                next.run.permitAcquired.set(true);
                if (readyRuns == null) {
                    readyRuns = new ArrayList<>();
                }
                readyRuns.add(next);
            }
        }
        if (cancelledRuns != null) {
            for (WarmRun cancelledRun : cancelledRuns) {
                cancelledRun.finish(null);
            }
        }
        if (readyRuns != null) {
            for (int i = 0; i < readyRuns.size(); i++) {
                PendingWarmStart next = readyRuns.get(i);
                boolean dispatched = false;
                try {
                    if (closed.get() == false) {
                        externalIoExecutor.execute(() -> startRunSafely(next.run, next.starter));
                        dispatched = true;
                    }
                } catch (EsRejectedExecutionException e) {
                    logger.debug("skipping external dataset warming task; executor rejected execution", e);
                } catch (Throwable t) {
                    next.run.finish(t);
                    if (t instanceof Error err) {
                        for (int j = i + 1; j < readyRuns.size(); j++) {
                            readyRuns.get(j).run.finish(t);
                        }
                        throw err;
                    }
                    continue;
                }
                if (dispatched == false) {
                    next.run.finish(null);
                }
            }
        }
    }

    private void runWithContextAndCancelHooks(WarmRun run, Runnable work) {
        try (
            ThreadContext.StoredContext ignoredCtx = threadPool.getThreadContext().stashContext();
            Releasable ignoredIo = ExternalPlanningIo.activate(run.reservation.planningIo());
            Releasable ignoredCache = CacheInsertionObserver.activate(run.cacheObserver);
            Releasable ignoredGate = BudgetedStorageProvider.activateGate(run.warmingGate)
        ) {
            threadPool.getThreadContext().markAsSystemContext();
            StorageRetryCancellation.runWithCancellation(
                run.cancelledSupplier,
                () -> StorageRetryCancellation.callWithCancelHooks(run.cancelHooks, () -> {
                    work.run();
                    return null;
                })
            );
        }
    }

    private boolean executeOnIoPool(Runnable task) {
        if (closed.get()) {
            return false;
        }
        try {
            externalIoExecutor.execute(task);
            return true;
        } catch (EsRejectedExecutionException e) {
            logger.debug("skipping external dataset warming task; executor rejected execution", e);
            return false;
        }
    }

    private void scheduleTtlHalfTimer(WarmBudget budget, long ttlMs) {
        long halfTtlMs = Math.max(1L, ttlMs / 2L);
        try {
            Scheduler.ScheduledCancellable timer = threadPool.schedule(() -> {
                budget.stop();
                cancelBudgetRuns(budget, DataSourceUsageAccumulator.WARMING_ABORT_TTL);
            }, TimeValue.timeValueMillis(halfTtlMs), threadPool.executor(ThreadPool.Names.GENERIC));
            budget.setTtlTimer(timer);
        } catch (EsRejectedExecutionException e) {
            logger.debug("skipping external dataset warming TTL/2 timer; scheduler rejected execution", e);
        }
    }

    private void cancelBudgetRuns(WarmBudget budget, int reasonIndex) {
        for (WarmRun run : activeTargets.values()) {
            if (run.budget == budget) {
                run.cancel(reasonIndex);
            }
        }
        List<WarmRun> queuedToFinish = null;
        synchronized (queueLock) {
            if (pendingWarmStarts.isEmpty() == false) {
                List<PendingWarmStart> kept = new ArrayList<>(pendingWarmStarts.size());
                for (PendingWarmStart pending : pendingWarmStarts) {
                    if (pending.run.budget == budget) {
                        if (queuedToFinish == null) {
                            queuedToFinish = new ArrayList<>();
                        }
                        queuedToFinish.add(pending.run);
                    } else {
                        kept.add(pending);
                    }
                }
                if (queuedToFinish != null) {
                    pendingWarmStarts.clear();
                    pendingWarmStarts.addAll(kept);
                }
            }
        }
        if (queuedToFinish != null) {
            for (WarmRun run : queuedToFinish) {
                run.cancel(reasonIndex);
                run.finish(null);
            }
        }
    }

    private void cancelInvalidPollRuns() {
        for (WarmRun run : activeTargets.values()) {
            if (run.batchValid.getAsBoolean() == false) {
                run.budget.stop();
                run.cancel(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
            }
        }
        List<WarmRun> queuedToFinish = null;
        synchronized (queueLock) {
            if (pendingWarmStarts.isEmpty() == false) {
                List<PendingWarmStart> kept = new ArrayList<>(pendingWarmStarts.size());
                for (PendingWarmStart pending : pendingWarmStarts) {
                    if (pending.run.batchValid.getAsBoolean() == false) {
                        if (queuedToFinish == null) {
                            queuedToFinish = new ArrayList<>();
                        }
                        queuedToFinish.add(pending.run);
                    } else {
                        kept.add(pending);
                    }
                }
                if (queuedToFinish != null) {
                    pendingWarmStarts.clear();
                    pendingWarmStarts.addAll(kept);
                }
            }
        }
        if (queuedToFinish != null) {
            for (WarmRun run : queuedToFinish) {
                run.budget.stop();
                run.cancel(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
                run.finish(null);
            }
        }
    }

    private void cancelAllInFlight(int reasonIndex) {
        Scheduler.ScheduledCancellable pending = scheduledStartup;
        scheduledStartup = null;
        if (pending != null) {
            pending.cancel();
        }
        synchronized (pollLock) {
            cancelScheduledPollLocked();
        }
        for (WarmRun run : activeTargets.values()) {
            run.budget.cancelTtlTimer();
            run.cancel(reasonIndex);
        }
        List<PendingWarmStart> drained = null;
        synchronized (queueLock) {
            if (pendingWarmStarts.isEmpty() == false) {
                drained = new ArrayList<>(pendingWarmStarts.size());
                while (pendingWarmStarts.isEmpty() == false) {
                    drained.add(pendingWarmStarts.removeFirst());
                }
            }
        }
        if (drained != null) {
            for (PendingWarmStart queued : drained) {
                queued.run.budget.cancelTtlTimer();
                queued.run.cancel(reasonIndex);
                queued.run.finish(null);
            }
        }
    }

    @Nullable
    private static Throwable unwrapWarmFailure(Throwable failure) {
        if (failure instanceof TaskCancelledException tce) {
            if (tce.getCause() != null && ExceptionsHelper.unwrap(tce.getCause(), TaskCancelledException.class) == null) {
                return tce.getCause();
            }
            return null;
        }
        if (ExceptionsHelper.unwrap(failure, TaskCancelledException.class) != null) {
            return null;
        }
        return failure;
    }

    private static boolean isThrottlingFailure(Throwable failure) {
        ExternalUnavailableException unavailable = (ExternalUnavailableException) ExceptionsHelper.unwrap(
            failure,
            ExternalUnavailableException.class
        );
        return unavailable != null && (unavailable.throttling() || unavailable.condition() == ExternalException.Condition.STORE_THROTTLED);
    }

    private void recordAborted(int reasonIndex) {
        dataSourceModule.externalSourceMetrics().recordWarmingAborted(reasonIndex);
    }

    private boolean isCacheAtOrAboveFillCeiling() {
        long listingBudget = cacheService.listingBudgetBytes();
        if (listingBudget > 0L && cacheService.listingWeightBytes() >= listingBudget * MAX_CACHE_FILL_RATIO) {
            return true;
        }
        long schemaBudget = cacheService.schemaBudget();
        if (schemaBudget > 0L && cacheService.schemaWeightBytes() >= schemaBudget * MAX_CACHE_FILL_RATIO) {
            return true;
        }
        if (dataSourceModule.formatReaderRegistry().isExternalByteCacheUnderWritePressure()) {
            return true;
        }
        return dataSourceModule.formatReaderRegistry().maxFooterCacheFillRatio() >= MAX_CACHE_FILL_RATIO;
    }

    private boolean permitsLow() {
        for (int[] snap : dataSourceModule.permitSnapshots().values()) {
            int available = snap[0];
            int max = snap[1];
            // max > 1: with a single permit, warming holding it for Phase 1 would report 0 available and abort itself.
            if (max > 1 && available * 2L < max) {
                return true;
            }
        }
        return false;
    }

    private boolean checkTtlEligible(long ttlMs) {
        long threshold = Math.max(MIN_TTL_THRESHOLD_MS, 2L * lastWarmDurationMs.get());
        return ttlMs >= threshold;
    }

    private long footerCacheTtlMs() {
        return ExternalSourceCacheSettings.FOOTER_CACHE_TTL.get(settings).millis();
    }

    private long minListingAndFooterTtlMs() {
        long listingTtl = ExternalSourceCacheSettings.LISTING_TTL.get(settings).millis();
        return Math.min(listingTtl, footerCacheTtlMs());
    }

    private WarmBudget newWarmBudget() {
        int maxRequests = ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.get(settings);
        long maxBytes = maxWarmBytesForTests > 0L
            ? maxWarmBytesForTests
            : (long) maxRequests * ExternalSourceCacheSettings.FOOTER_TAIL_PREFETCH_BYTES;
        return new WarmBudget(maxRequests, maxBytes, clockMillis.getAsLong());
    }

    // Visible for testing
    void setMaxWarmBytesForTests(long maxBytes) {
        this.maxWarmBytesForTests = maxBytes;
    }

    // Visible for testing
    void setResolveTargetHookForTests(@Nullable Consumer<String> hook) {
        this.resolveTargetHookForTests = hook;
    }

    // Visible for testing
    void setBeforeFooterDispatchHookForTests(@Nullable Consumer<String> hook) {
        this.beforeFooterDispatchHookForTests = hook;
    }

    // Visible for testing
    void setOnListingRefreshHandledForTests(@Nullable Runnable hook) {
        this.onListingRefreshHandledForTests = hook;
    }

    // Visible for testing
    void setOnBatchDrainCompleteForTests(@Nullable Runnable hook) {
        this.onBatchDrainCompleteForTests = hook;
    }

    // Visible for testing
    int inFlightWarmCountForTests() {
        synchronized (queueLock) {
            return inFlightWarms;
        }
    }

    // Visible for testing
    int pendingWarmStartCountForTests() {
        synchronized (queueLock) {
            return pendingWarmStarts.size();
        }
    }

    private static boolean isRecovered(ClusterState state) {
        return state.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK) == false;
    }

    private boolean isDatasetClosed(ProjectId projectId, String datasetName) {
        ProjectMetadata project = clusterService.state().metadata().getProject(projectId);
        if (project == null) {
            return true;
        }
        DatasetMetadata datasets = DatasetMetadata.get(project);
        DataSourceMetadata dataSources = DataSourceMetadata.get(project);
        return datasets.get(datasetName) == null || DatasetRewriter.isClosed(datasetName, datasets, dataSources);
    }

    @Nullable
    private ResolvedTarget resolveTargetFromClusterState(WarmTarget target) {
        Consumer<String> hook = resolveTargetHookForTests;
        if (hook != null) {
            hook.accept(target.targetId());
        }
        if (target.kind() == RecentUseHintStore.Kind.URI) {
            if (target.dataSource() != null) {
                ProjectMetadata project = clusterService.state().metadata().getProject(target.projectId());
                if (project != null) {
                    DataSource ds = DataSourceMetadata.get(project).get(target.dataSource());
                    if (ds != null && ds.enabled() == false) {
                        return ResolvedTarget.closedTarget();
                    }
                }
            }
            return new ResolvedTarget(target.rawUri(), target.config(), null, false);
        }
        ProjectMetadata project = clusterService.state().metadata().getProject(target.projectId());
        if (project == null) {
            return null;
        }
        DatasetMetadata datasets = DatasetMetadata.get(project);
        DataSourceMetadata dataSources = DataSourceMetadata.get(project);
        Dataset dataset = datasets.get(target.dataset());
        if (dataset == null) {
            hintStore.pruneDatasets(target.projectId(), Set.of(target.dataset()));
            return null;
        }
        if (DatasetRewriter.isClosed(target.dataset(), datasets, dataSources)) {
            return ResolvedTarget.closedTarget();
        }
        DataSource parent = dataSources.get(dataset.dataSource().getName());
        if (parent == null) {
            return null;
        }
        return new ResolvedTarget(dataset.resource(), DatasetRewriter.datasetConfig(parent, dataset), dataset.mapping(), false);
    }

    private int[] selectNewestRangeAwareIndices(FileList fileList, Map<String, Object> config, int maxFiles) {
        return newestIndices(fileList, i -> fileList.version(i) != null && isRangeAwareFile(fileList.path(i), config), maxFiles);
    }

    private int[] findNewVersionedIndices(FileList listing, ListingSnapshot previous, Map<String, Object> config) {
        int maxFiles = ExternalSourceCacheSettings.WARMING_MAX_FILES_PER_DATASET.get(settings);
        return newestIndices(listing, i -> {
            String version = listing.version(i);
            if (version == null) {
                return false;
            }
            long mtime = listing.lastModifiedMillis(i);
            if (mtime < previous.oldestIncludedModifiedMillis()) {
                return false;
            }
            String pathStr = listing.path(i).toString();
            if (mtime == previous.oldestIncludedModifiedMillis()
                && previous.oldestIncludedPath() != null
                && pathStr.compareTo(previous.oldestIncludedPath()) < 0) {
                return false;
            }
            FileVersionKey key = new FileVersionKey(pathStr, version);
            return previous.newest().contains(key) == false && isRangeAwareFile(listing.path(i), config);
        }, maxFiles);
    }

    private static int[] newestIndices(FileList fileList, IntPredicate filter, int maxFiles) {
        int count = fileList.fileCount();
        List<Integer> candidates = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            if (filter.test(i)) {
                candidates.add(i);
            }
        }
        if (candidates.isEmpty()) {
            return new int[0];
        }
        candidates.sort((a, b) -> {
            int cmp = Long.compare(fileList.lastModifiedMillis(b), fileList.lastModifiedMillis(a));
            if (cmp != 0) {
                return cmp;
            }
            return fileList.path(b).toString().compareTo(fileList.path(a).toString());
        });
        int limit = Math.min(maxFiles, candidates.size());
        int[] selected = new int[limit];
        for (int i = 0; i < limit; i++) {
            selected[i] = candidates.get(i);
        }
        return selected;
    }

    private boolean isRangeAwareFile(StoragePath path, Map<String, Object> config) {
        String objectName = path.objectName();
        if (objectName == null) {
            return false;
        }
        try {
            FormatReader reader = FormatNameResolver.resolveReader(config, objectName, dataSourceModule.formatReaderRegistry());
            return reader instanceof RangeAwareFormatReader;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static ListingSnapshot snapshotFiles(FileList listing) {
        int count = listing.fileCount();
        if (count <= MAX_SEEN_FILES_PER_LISTING) {
            Set<FileVersionKey> set = new HashSet<>(Math.max(16, count * 2));
            for (int i = 0; i < count; i++) {
                String version = listing.version(i);
                if (version != null) {
                    set.add(new FileVersionKey(listing.path(i).toString(), version));
                }
            }
            return new ListingSnapshot(Collections.unmodifiableSet(set), Long.MIN_VALUE, null);
        }
        int[] newest = newestIndices(listing, i -> listing.version(i) != null, MAX_SEEN_FILES_PER_LISTING);
        Set<FileVersionKey> set = new HashSet<>(Math.max(16, newest.length * 2));
        for (int idx : newest) {
            set.add(new FileVersionKey(listing.path(idx).toString(), listing.version(idx)));
        }
        long oldestCutoff = newest.length == 0 ? Long.MIN_VALUE : listing.lastModifiedMillis(newest[newest.length - 1]);
        String oldestPath = newest.length == 0 ? null : listing.path(newest[newest.length - 1]).toString();
        return new ListingSnapshot(Collections.unmodifiableSet(set), oldestCutoff, oldestPath);
    }

    @Nullable
    private static String extractDatasetName(@Nullable Map<String, Object> config) {
        if (config == null) {
            return null;
        }
        Object raw = config.get(ExternalSourceResolver.DATASET_CONTEXT_KEY);
        if (raw instanceof Map<?, ?> map && map.get("dataset") instanceof String name) {
            return name;
        }
        return null;
    }

    /** Returns the number of currently active background warming runs (for diagnostics and testing). */
    public int activeWarmCount() {
        return activeTargets.size();
    }

    // Visible for testing
    RecentUseHintStore hintStore() {
        return hintStore;
    }

    private record PendingWarmStart(WarmRun run, Runnable starter) {}

    private record FileVersionKey(String path, String version) {}

    private record ListingSnapshot(Set<FileVersionKey> newest, long oldestIncludedModifiedMillis, @Nullable String oldestIncludedPath) {}

    private record ResolvedTarget(
        @Nullable String path,
        @Nullable Map<String, Object> config,
        @Nullable DatasetMapping declaredMapping,
        boolean closed
    ) {
        static ResolvedTarget closedTarget() {
            return new ResolvedTarget(null, null, null, true);
        }
    }

    private record WarmTarget(
        RecentUseHintStore.Kind kind,
        ProjectId projectId,
        @Nullable String dataset,
        @Nullable String dataSource,
        @Nullable String rawUri,
        Map<String, Object> config
    ) {
        WarmTarget {
            projectId = projectId == null ? ProjectId.DEFAULT : projectId;
        }

        static WarmTarget forDataset(ProjectId projectId, String dataset) {
            return new WarmTarget(RecentUseHintStore.Kind.DATASET, projectId, dataset, null, null, Map.of());
        }

        static WarmTarget forUri(@Nullable String dataSource, String rawUri, @Nullable Map<String, Object> config) {
            return forUri(ProjectId.DEFAULT, dataSource, rawUri, config);
        }

        static WarmTarget forUri(ProjectId projectId, @Nullable String dataSource, String rawUri, @Nullable Map<String, Object> config) {
            return new WarmTarget(
                RecentUseHintStore.Kind.URI,
                projectId,
                null,
                dataSource,
                rawUri,
                config == null || config.isEmpty() ? Map.of() : Collections.unmodifiableMap(new TreeMap<>(config))
            );
        }

        static WarmTarget fromHint(RecentUseHintStore.HintEntry entry) {
            return new WarmTarget(entry.kind(), entry.projectId(), entry.dataset(), entry.dataSource(), entry.uri(), entry.config());
        }

        String targetId() {
            String prefix = projectId.equals(ProjectId.DEFAULT) ? "" : "project:" + projectId.id() + ":";
            if (kind == RecentUseHintStore.Kind.DATASET) {
                return prefix + "dataset:" + dataset;
            }
            return prefix + "uri:" + (dataSource == null ? "" : dataSource + ":") + rawUri + ":" + config;
        }
    }

    private final class WarmRun {
        final String targetId;
        final ProjectId projectId;
        @Nullable
        final String datasetName;
        final WarmBudget budget;
        final ExternalPlanningReservation reservation;
        final List<Releasable> cancelHooks = new CopyOnWriteArrayList<>();
        final AtomicBoolean cancelled = new AtomicBoolean();
        final AtomicBoolean abortRecorded = new AtomicBoolean();
        final AtomicBoolean finished = new AtomicBoolean();
        final AtomicBoolean permitAcquired = new AtomicBoolean();
        final AtomicBoolean inPhase2 = new AtomicBoolean();
        final AtomicInteger insertedListings = new AtomicInteger();
        final AtomicInteger insertedSchemas = new AtomicInteger();
        final Object footerBytesCounterLock = new Object();
        boolean footerBytesSnapshotted;
        final AtomicInteger insertedFooterBytes = new AtomicInteger();
        final AtomicInteger insertedParsedFooters = new AtomicInteger();
        final AtomicLong runBytes = new AtomicLong();
        final AtomicLong runRequests = new AtomicLong();
        final long startMs;
        final long ttlMs;
        final ActionListener<Void> outerListener;
        final BooleanSupplier batchValid;
        final BooleanSupplier cancelledSupplier;
        final Executor runExecutor;
        final FileSplitProvider.WarmingGate warmingGate;
        final CacheInsertionObserver cacheObserver;

        WarmRun(
            String targetId,
            ProjectId projectId,
            @Nullable String datasetName,
            WarmBudget budget,
            long ttlMs,
            ActionListener<Void> outerListener
        ) {
            this(targetId, projectId, datasetName, budget, ttlMs, outerListener, () -> true);
        }

        WarmRun(
            String targetId,
            ProjectId projectId,
            @Nullable String datasetName,
            WarmBudget budget,
            long ttlMs,
            ActionListener<Void> outerListener,
            BooleanSupplier batchValid
        ) {
            this.targetId = targetId;
            this.projectId = projectId == null ? ProjectId.DEFAULT : projectId;
            this.datasetName = datasetName;
            this.budget = budget;
            this.reservation = new ExternalPlanningReservation(requestBreaker);
            this.startMs = clockMillis.getAsLong();
            this.ttlMs = ttlMs;
            this.outerListener = ActionListener.notifyOnce(outerListener);
            this.batchValid = Objects.requireNonNull(batchValid, "batchValid");
            this.cancelledSupplier = this::checkCancelled;
            this.runExecutor = ExternalIoExecutors.preserving(externalIoExecutor, command -> {
                try {
                    runWithContextAndCancelHooks(this, command);
                } catch (Error err) {
                    finish(err);
                    throw err;
                }
            });
            this.cacheObserver = new CacheInsertionObserver() {
                @Override
                public void onListingInserted() {
                    insertedListings.incrementAndGet();
                }

                @Override
                public void onSchemaInserted() {
                    insertedSchemas.incrementAndGet();
                }

                @Override
                public void onFooterBytesInserted() {
                    boolean late;
                    synchronized (footerBytesCounterLock) {
                        late = footerBytesSnapshotted;
                        if (late == false) {
                            insertedFooterBytes.incrementAndGet();
                        }
                    }
                    if (late) {
                        // Async disk write completed after run snapshotted its per-run counter;
                        // credit node global metrics without mutating the finished run's snapshot.
                        dataSourceModule.externalSourceMetrics()
                            .recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES, 1L);
                    }
                }

                @Override
                public void onParsedFooterInserted() {
                    insertedParsedFooters.incrementAndGet();
                }
            };
            this.warmingGate = new FileSplitProvider.WarmingGate() {
                @Override
                public int maxFooterConcurrency(int defaultConcurrency) {
                    int remaining = budget.remainingRequests(reservation.planningIo());
                    return Math.max(1, Math.min(defaultConcurrency, Math.min(maxConcurrentWarms, remaining)));
                }

                @Override
                @Nullable
                public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                    if (cancelledSupplier.getAsBoolean()) {
                        return null;
                    }
                    if (isCacheAtOrAboveFillCeiling() || permitsLow()) {
                        budget.stop();
                        recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
                        return null;
                    }
                    return budget.tryReserveIo(
                        requestedRequests,
                        requestedBytes,
                        reservation.planningIo(),
                        () -> recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET),
                        (actualBytes, actualRequests) -> addRunIo(actualBytes, actualRequests)
                    );
                }

                @Override
                public void recordUnreservedIo(long actualBytes, long actualRequests) {
                    budget.recordCompletedIo(actualBytes, actualRequests);
                    addRunIo(actualBytes, actualRequests);
                }

                @Override
                public void onThrottled() {
                    budget.stop();
                    recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_ERROR);
                }
            };
        }

        void addRunIo(long bytes, long requests) {
            if (bytes > 0L) {
                runBytes.addAndGet(bytes);
            }
            if (requests > 0L) {
                runRequests.addAndGet(requests);
            }
        }

        void cancel(int reasonIndex) {
            triggerLazyCancel(reasonIndex);
        }

        void triggerLazyCancel(int reasonIndex) {
            if (cancelled.compareAndSet(false, true)) {
                recordAbortOnce(reasonIndex);
                try {
                    threadPool.executor(ThreadPool.Names.GENERIC)
                        .execute(() -> cancelHooks.forEach(StorageRetryCancellation::closeAbortBestEffort));
                } catch (EsRejectedExecutionException e) {
                    logger.debug("skipping async external dataset warming cancel-hook sweep; executor rejected execution", e);
                }
            }
        }

        void recordAbortOnce(int reasonIndex) {
            if (abortRecorded.compareAndSet(false, true)) {
                recordAborted(reasonIndex);
            }
        }

        boolean checkCancelled() {
            if (cancelled.get()) {
                return true;
            }
            if (closed.get() || isEnabled() == false) {
                triggerLazyCancel(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
                return true;
            }
            if (batchValid.getAsBoolean() == false) {
                budget.stop();
                triggerLazyCancel(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
                return true;
            }
            if (datasetName != null && isDatasetClosed(projectId, datasetName)) {
                triggerLazyCancel(DataSourceUsageAccumulator.WARMING_ABORT_DATASET_CLOSED);
                return true;
            }
            if (clockMillis.getAsLong() - budget.startMs() >= ttlMs / 2L) {
                budget.stop();
                triggerLazyCancel(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
                return true;
            }
            if (inPhase2.get() == false
                && (budget.wouldExceed(reservation.planningIo()) || isCacheAtOrAboveFillCeiling() || permitsLow())) {
                budget.stop();
                triggerLazyCancel(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
                return true;
            }
            return false;
        }

        void finish(@Nullable Throwable failure) {
            if (finished.compareAndSet(false, true) == false) {
                return;
            }
            try {
                long[] rem = reservation.planningIo().snapshotAndReset();
                addRunIo(rem[0], rem[1]);
                budget.recordCompletedIo(rem[0], rem[1]);

                long bytes = runBytes.get();
                long requests = runRequests.get();
                long durationMs = Math.max(0L, clockMillis.getAsLong() - startMs);
                if (failure == null && cancelled.get() == false && abortRecorded.get() == false) {
                    lastWarmDurationMs.set(durationMs);
                }
                ExternalSourceMetrics metrics = dataSourceModule.externalSourceMetrics();
                metrics.recordWarmingRun(bytes, requests, durationMs);

                long listings = insertedListings.get();
                if (listings > 0L) {
                    metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING, listings);
                }
                long schemas = insertedSchemas.get();
                if (schemas > 0L) {
                    metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_SCHEMA, schemas);
                }
                final long footerBytesCount;
                synchronized (footerBytesCounterLock) {
                    footerBytesSnapshotted = true;
                    footerBytesCount = insertedFooterBytes.get();
                }
                if (footerBytesCount > 0L) {
                    metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES, footerBytesCount);
                }
                long parsedFootersCount = insertedParsedFooters.get();
                if (parsedFootersCount > 0L) {
                    metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER, parsedFootersCount);
                }

                if (failure == null) {
                    if (cancelled.get() == false) {
                        budget.resetConsecutiveErrors();
                    }
                } else {
                    Throwable effective = unwrapWarmFailure(failure);
                    if (effective != null) {
                        if (ExceptionsHelper.unwrap(effective, CircuitBreakingException.class) != null) {
                            budget.stop();
                            recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_BREAKER);
                        } else if (isThrottlingFailure(effective)) {
                            budget.stop();
                            recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_ERROR);
                        } else {
                            if (ExceptionsHelper.maybeError(effective).isPresent() || budget.recordErrorAndCheckStop()) {
                                budget.stop();
                            }
                            recordAbortOnce(DataSourceUsageAccumulator.WARMING_ABORT_ERROR);
                        }
                    }
                    logger.debug(() -> "background cache warming ended for [" + targetId + "]", failure);
                }
            } finally {
                IOUtils.closeWhileHandlingException(reservation);
                activeTargets.remove(targetId, this);
                releaseWarmPermit(this);
                if (failure != null && ExceptionsHelper.maybeError(failure).isPresent()) {
                    outerListener.onFailure(
                        failure instanceof Exception ex ? ex : new ElasticsearchException("background cache warming failed", failure)
                    );
                } else {
                    outerListener.onResponse(null);
                }
            }
        }
    }

    static final class WarmBudget {
        private final long maxRequests;
        private final long maxBytes;
        private final long startMs;
        private long committedRequests;
        private long committedBytes;
        private int inFlightRequests;
        private long inFlightReservedBytes;
        private int consecutiveErrors;
        private volatile boolean stopped;
        private volatile boolean timerCancelled;
        @Nullable
        private volatile Scheduler.ScheduledCancellable ttlTimer;

        WarmBudget(long maxRequests, long maxBytes, long startMs) {
            this.maxRequests = maxRequests;
            this.maxBytes = maxBytes;
            this.startMs = startMs;
        }

        long startMs() {
            return startMs;
        }

        void setTtlTimer(@Nullable Scheduler.ScheduledCancellable timer) {
            this.ttlTimer = timer;
            if (timerCancelled && timer != null) {
                timer.cancel();
            }
        }

        void cancelTtlTimer() {
            timerCancelled = true;
            Scheduler.ScheduledCancellable timer = ttlTimer;
            ttlTimer = null;
            if (timer != null) {
                timer.cancel();
            }
        }

        synchronized void recordCompletedIo(long bytes, long requests) {
            if (bytes > 0L) {
                committedBytes += bytes;
            }
            if (requests > 0L) {
                committedRequests += requests;
            }
        }

        synchronized boolean wouldExceed(ExternalPlanningIo planningIo) {
            return committedRequests + planningIo.requestCount() >= maxRequests || committedBytes + planningIo.bytesRead() >= maxBytes;
        }

        @FunctionalInterface
        interface IoConsumer {
            void accept(long bytes, long requests);
        }

        synchronized int remainingRequests(ExternalPlanningIo planningIo) {
            return (int) Math.max(0L, maxRequests - (committedRequests + planningIo.requestCount() + inFlightRequests));
        }

        synchronized int inFlightRequestsForTests() {
            return inFlightRequests;
        }

        synchronized long committedRequestsForTests() {
            return committedRequests;
        }

        @Nullable
        synchronized FileSplitProvider.WarmingGate.IoReservation tryReserveIo(
            int requestedRequests,
            long requestedBytes,
            ExternalPlanningIo planningIo,
            Runnable onBudgetExhausted,
            IoConsumer onReconciled
        ) {
            if (stopped || requestedRequests <= 0) {
                return null;
            }
            long needBytes = Math.max(0L, requestedBytes);
            if (committedRequests + planningIo.requestCount() + inFlightRequests + requestedRequests > maxRequests
                || committedBytes + planningIo.bytesRead() + inFlightReservedBytes + needBytes > maxBytes) {
                stopped = true;
                onBudgetExhausted.run();
                return null;
            }
            inFlightRequests += requestedRequests;
            inFlightReservedBytes += needBytes;
            AtomicBoolean reconciled = new AtomicBoolean();
            return (actualBytes, actualRequests) -> {
                if (reconciled.compareAndSet(false, true)) {
                    synchronized (WarmBudget.this) {
                        inFlightRequests = Math.max(0, inFlightRequests - requestedRequests);
                        inFlightReservedBytes = Math.max(0L, inFlightReservedBytes - needBytes);
                        if (actualBytes > 0L) {
                            committedBytes += actualBytes;
                        }
                        if (actualRequests > 0L) {
                            committedRequests += actualRequests;
                        }
                    }
                    onReconciled.accept(actualBytes, actualRequests);
                }
            };
        }

        synchronized void resetConsecutiveErrors() {
            consecutiveErrors = 0;
        }

        synchronized boolean recordErrorAndCheckStop() {
            consecutiveErrors += 1;
            return consecutiveErrors >= MAX_CONSECUTIVE_ERRORS;
        }

        void stop() {
            stopped = true;
        }

        boolean isStopped() {
            return stopped;
        }
    }
}
