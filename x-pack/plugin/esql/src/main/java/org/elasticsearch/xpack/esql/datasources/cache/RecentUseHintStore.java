/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongSupplier;

/**
 * Bounded node-local MRU store of recently queried external datasets and sanitized ad-hoc URIs.
 * <p>
 * Maintains up to {@value #MAX_ENTRIES} entries ({@value #MAX_SERIALIZED_BYTES} byte JSON cap,
 * {@value #MAX_ENTRY_BYTES} byte per-entry cap) persisted via debounced single-flight atomic writes
 * to {@code <data>/esql-warming/recent-datasets.json}. Refuses any URI carrying userinfo, query
 * strings, or fragments, and any ad-hoc query carrying secret {@code WITH} settings or URL-valued
 * credentials.
 */
public final class RecentUseHintStore implements Releasable {

    private static final Logger logger = LogManager.getLogger(RecentUseHintStore.class);

    public static final String DIR_NAME = "esql-warming";
    public static final String FILE_NAME = "recent-datasets.json";
    public static final String TEMP_FILE_NAME = "recent-datasets.json.tmp";
    public static final int SCHEMA_VERSION = 1;
    public static final int MAX_ENTRIES = 64;
    public static final int MAX_SERIALIZED_BYTES = 16 * 1024;
    public static final int MAX_ENTRY_BYTES = MAX_SERIALIZED_BYTES / 16;
    public static final TimeValue DEFAULT_DEBOUNCE_DELAY = TimeValue.timeValueSeconds(30);

    private static final byte[] PAYLOAD_PREFIX = ("{\"version\":" + SCHEMA_VERSION + ",\"entries\":[").getBytes(StandardCharsets.UTF_8);
    private static final byte[] PAYLOAD_SUFFIX = "]}".getBytes(StandardCharsets.UTF_8);

    private static final Comparator<HintEntry> MRU_ORDER = Comparator.comparingLong(HintEntry::lastUsedEpochMs)
        .reversed()
        .thenComparing(Comparator.comparingLong(HintEntry::hitCount).reversed())
        .thenComparing(HintEntry::key);

    /** Entry target kind stored in {@value #FILE_NAME}. */
    public enum Kind {
        DATASET,
        URI;

        @Nullable
        static Kind fromWire(String value) {
            return switch (value) {
                case "dataset" -> DATASET;
                case "uri" -> URI;
                default -> null;
            };
        }
    }

    /** Structured deduplication key for a dataset or sanitized ad-hoc URI hint. */
    record HintKey(Kind kind, ProjectId projectId, @Nullable String datasetOrDataSource, @Nullable String uri, Map<String, Object> config)
        implements
            Comparable<HintKey> {

        @Override
        public int compareTo(HintKey other) {
            int cmp = kind.compareTo(other.kind);
            if (cmp != 0) {
                return cmp;
            }
            cmp = projectId.id().compareTo(other.projectId.id());
            if (cmp != 0) {
                return cmp;
            }
            cmp = Objects.toString(datasetOrDataSource, "").compareTo(Objects.toString(other.datasetOrDataSource, ""));
            if (cmp != 0) {
                return cmp;
            }
            cmp = Objects.toString(uri, "").compareTo(Objects.toString(other.uri, ""));
            if (cmp != 0) {
                return cmp;
            }
            return compareConfigs(config, other.config);
        }

        private static int compareConfigs(Map<String, Object> a, Map<String, Object> b) {
            int cmp = Integer.compare(a.size(), b.size());
            if (cmp != 0) {
                return cmp;
            }
            Iterator<Map.Entry<String, Object>> itA = a.entrySet().iterator();
            Iterator<Map.Entry<String, Object>> itB = b.entrySet().iterator();
            while (itA.hasNext() && itB.hasNext()) {
                Map.Entry<String, Object> eA = itA.next();
                Map.Entry<String, Object> eB = itB.next();
                cmp = eA.getKey().compareTo(eB.getKey());
                if (cmp != 0) {
                    return cmp;
                }
                cmp = Objects.toString(eA.getValue(), "").compareTo(Objects.toString(eB.getValue(), ""));
                if (cmp != 0) {
                    return cmp;
                }
                String clsA = eA.getValue() == null ? "" : eA.getValue().getClass().getName();
                String clsB = eB.getValue() == null ? "" : eB.getValue().getClass().getName();
                cmp = clsA.compareTo(clsB);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        }
    }

    /** One recent-use hint entry persisted in MRU order. */
    public record HintEntry(
        Kind kind,
        ProjectId projectId,
        @Nullable String dataset,
        @Nullable String dataSource,
        @Nullable String uri,
        Map<String, Object> config,
        long lastUsedEpochMs,
        long hitCount,
        @Nullable String formatHint
    ) {
        public HintEntry {
            Objects.requireNonNull(kind, "kind");
            projectId = projectId == null ? ProjectId.DEFAULT : projectId;
            config = normalizeConfig(config);
            if (hitCount < 1) {
                throw new IllegalArgumentException("hitCount must be >= 1");
            }
        }

        private static Map<String, Object> normalizeConfig(@Nullable Map<String, Object> raw) {
            if (raw == null || raw.isEmpty()) {
                return Map.of();
            }
            TreeMap<String, Object> copy = new TreeMap<>();
            for (Map.Entry<String, Object> e : raw.entrySet()) {
                copy.put(e.getKey(), normalizeNumericOption(e.getValue()));
            }
            return Collections.unmodifiableMap(copy);
        }

        HintKey key() {
            return new HintKey(kind, projectId, kind == Kind.DATASET ? dataset : dataSource, uri, config);
        }
    }

    @FunctionalInterface
    interface DebounceScheduler {
        Releasable schedule(Runnable task, TimeValue delay);
    }

    @Nullable
    private final Path hintFile;
    private final Set<String> secretSettingNames;
    private final LongSupplier clockMillis;
    private final TimeValue debounceDelay;
    @Nullable
    private final DebounceScheduler scheduler;
    private final Runnable beforeWriteHook;
    private final Object lock = new Object();
    private final Object flushLock = new Object();
    private final Map<HintKey, HintEntry> entries = new HashMap<>();
    private boolean dirty;
    private boolean flushInProgress;
    private boolean closed;
    private boolean warnedWrite;
    @Nullable
    private Releasable scheduledFlush;

    /**
     * Creates a store persisting to {@code <data>/esql-warming/recent-datasets.json}.
     * Callers must construct this store only after {@code secretSettingNames} (such as
     * {@code EsqlPlugin#dataSourceSecretSettingNames}) has been fully populated.
     */
    public RecentUseHintStore(@Nullable NodeEnvironment nodeEnvironment, ThreadPool threadPool, Set<String> secretSettingNames) {
        this(nodeEnvironment, threadPool, secretSettingNames, System::currentTimeMillis);
    }

    /** Creates a hint store using the supplied millisecond clock (intended for deterministic testing). */
    public RecentUseHintStore(
        @Nullable NodeEnvironment nodeEnvironment,
        ThreadPool threadPool,
        Set<String> secretSettingNames,
        LongSupplier clockMillis
    ) {
        this(
            resolveHintFile(nodeEnvironment),
            secretSettingNames,
            clockMillis,
            DEFAULT_DEBOUNCE_DELAY,
            threadPool == null ? null : (task, delay) -> {
                try {
                    Scheduler.ScheduledCancellable cancellable = threadPool.schedule(new AbstractRunnable() {
                        @Override
                        public void onFailure(Exception e) {
                            logger.warn("failed to flush recent dataset hints", e);
                        }

                        @Override
                        protected void doRun() {
                            task.run();
                        }
                    }, delay, threadPool.generic());
                    return cancellable::cancel;
                } catch (EsRejectedExecutionException e) {
                    logger.debug("skipping debounced hint flush; thread pool rejected execution", e);
                    return () -> {};
                }
            }
        );
    }

    RecentUseHintStore(
        @Nullable Path hintFile,
        Set<String> secretSettingNames,
        LongSupplier clockMillis,
        TimeValue debounceDelay,
        @Nullable DebounceScheduler scheduler
    ) {
        this(hintFile, secretSettingNames, clockMillis, debounceDelay, scheduler, () -> {});
    }

    RecentUseHintStore(
        @Nullable Path hintFile,
        Set<String> secretSettingNames,
        LongSupplier clockMillis,
        TimeValue debounceDelay,
        @Nullable DebounceScheduler scheduler,
        Runnable beforeWriteHook
    ) {
        this.hintFile = hintFile;
        this.secretSettingNames = normalizeSecretNames(secretSettingNames);
        this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
        this.debounceDelay = Objects.requireNonNull(debounceDelay, "debounceDelay");
        this.scheduler = scheduler;
        this.beforeWriteHook = Objects.requireNonNull(beforeWriteHook, "beforeWriteHook");
        loadFromDisk();
    }

    @Nullable
    static Path resolveHintFile(@Nullable NodeEnvironment nodeEnvironment) {
        return nodeEnvironment != null && nodeEnvironment.hasNodeFile()
            ? nodeEnvironment.nodeDataPaths()[0].resolve(DIR_NAME).resolve(FILE_NAME)
            : null;
    }

    /** Returns active hint entries ordered by recency ({@code lastUsedEpochMs} desc, {@code hitCount} desc). */
    public List<HintEntry> entries() {
        synchronized (lock) {
            return snapshotMruLocked();
        }
    }

    /** Returns {@code true} if the given declared dataset is currently tracked in the MRU store. */
    public boolean containsDataset(String dataset) {
        return containsDataset(ProjectId.DEFAULT, dataset);
    }

    /** Returns {@code true} if the given project-scoped dataset is currently tracked in the MRU store. */
    public boolean containsDataset(ProjectId projectId, String dataset) {
        if (dataset == null || dataset.isBlank()) {
            return false;
        }
        ProjectId owner = projectId == null ? ProjectId.DEFAULT : projectId;
        HintKey key = new HintKey(Kind.DATASET, owner, dataset, null, Map.of());
        synchronized (lock) {
            return entries.containsKey(key);
        }
    }

    /** Returns {@code true} if the given sanitized ad-hoc URI is currently tracked in the MRU store. */
    public boolean containsUri(@Nullable String dataSource, String rawUri, @Nullable Map<String, Object> config) {
        HintEntry candidate = uriEntry(ProjectId.DEFAULT, dataSource, rawUri, config, 0L, 1L, null);
        if (candidate == null) {
            return false;
        }
        synchronized (lock) {
            return entries.containsKey(candidate.key());
        }
    }

    public boolean isPersistenceEnabled() {
        return hintFile != null;
    }

    /** Records use of a declared dataset in {@link ProjectId#DEFAULT} and schedules a debounced flush. */
    public boolean recordDataset(String dataset, @Nullable String formatHint) {
        return recordDataset(ProjectId.DEFAULT, dataset, formatHint);
    }

    /** Records use of a declared dataset in {@code projectId} and schedules a debounced flush. */
    public boolean recordDataset(ProjectId projectId, String dataset, @Nullable String formatHint) {
        if (dataset == null || dataset.isBlank()) {
            return false;
        }
        ProjectId owner = projectId == null ? ProjectId.DEFAULT : projectId;
        String cleanFmt = formatHint == null || formatHint.isBlank() ? null : formatHint;
        HintEntry candidate = new HintEntry(Kind.DATASET, owner, dataset, null, null, Map.of(), clockMillis.getAsLong(), 1L, cleanFmt);
        if (exceedsEntrySizeCap(candidate)) {
            return false;
        }
        synchronized (lock) {
            if (closed || upsertLocked(candidate) == false) {
                return false;
            }
            markDirtyAndScheduleLocked();
            return true;
        }
    }

    /**
     * Records use of an ad-hoc URI if and only if the URI, any comma-separated segments, and {@code config}
     * are strictly secret-free and within {@value #MAX_ENTRY_BYTES} serialized bytes.
     */
    public boolean recordUri(
        @Nullable String dataSource,
        String rawUri,
        @Nullable Map<String, Object> config,
        @Nullable String formatHint
    ) {
        return recordUri(ProjectId.DEFAULT, dataSource, rawUri, config, formatHint);
    }

    /** Project-scoped variant of {@link #recordUri(String, String, Map, String)}. */
    public boolean recordUri(
        ProjectId projectId,
        @Nullable String dataSource,
        String rawUri,
        @Nullable Map<String, Object> config,
        @Nullable String formatHint
    ) {
        HintEntry candidate = uriEntry(
            projectId == null ? ProjectId.DEFAULT : projectId,
            dataSource,
            rawUri,
            config,
            clockMillis.getAsLong(),
            1L,
            formatHint
        );
        if (candidate == null) {
            return false;
        }
        synchronized (lock) {
            if (closed || upsertLocked(candidate) == false) {
                return false;
            }
            markDirtyAndScheduleLocked();
            return true;
        }
    }

    /** Prunes any dataset entry matching {@code datasetsToRemove} in {@link ProjectId#DEFAULT}. */
    public int pruneDatasets(Set<String> datasetsToRemove) {
        return pruneDatasets(ProjectId.DEFAULT, datasetsToRemove);
    }

    /** Prunes any dataset entry matching {@code datasetsToRemove} in {@code projectId} and schedules a debounced flush if changed. */
    public int pruneDatasets(ProjectId projectId, Set<String> datasetsToRemove) {
        if (datasetsToRemove == null || datasetsToRemove.isEmpty()) {
            return 0;
        }
        ProjectId owner = projectId == null ? ProjectId.DEFAULT : projectId;
        synchronized (lock) {
            if (closed || entries.isEmpty()) {
                return 0;
            }
            int removed = 0;
            var it = entries.entrySet().iterator();
            while (it.hasNext()) {
                HintEntry entry = it.next().getValue();
                if (entry.kind() == Kind.DATASET && entry.projectId().equals(owner) && datasetsToRemove.contains(entry.dataset())) {
                    it.remove();
                    removed++;
                }
            }
            if (removed > 0) {
                markDirtyAndScheduleLocked();
            }
            return removed;
        }
    }

    @Nullable
    private HintEntry uriEntry(
        ProjectId projectId,
        @Nullable String dataSource,
        String rawUri,
        @Nullable Map<?, ?> rawConfig,
        long lastUsedEpochMs,
        long hitCount,
        @Nullable String formatHint
    ) {
        String cleanUri = sanitizeUri(rawUri);
        if (cleanUri == null) {
            return null;
        }
        Map<String, Object> safeCfg = sanitizeAndCopyConfig(rawConfig);
        if (safeCfg == null) {
            return null;
        }
        String cleanDs = dataSource == null || dataSource.isBlank() ? null : dataSource;
        String cleanFmt = formatHint == null || formatHint.isBlank() ? null : formatHint;
        HintEntry entry = new HintEntry(Kind.URI, projectId, null, cleanDs, cleanUri, safeCfg, lastUsedEpochMs, hitCount, cleanFmt);
        return exceedsEntrySizeCap(entry) ? null : entry;
    }

    private boolean upsertLocked(HintEntry candidate) {
        HintKey key = candidate.key();
        HintEntry existing = entries.get(key);
        HintEntry updated = candidate;
        if (existing != null) {
            long ts = Math.max(existing.lastUsedEpochMs(), candidate.lastUsedEpochMs());
            long hits = existing.hitCount() == Long.MAX_VALUE ? Long.MAX_VALUE : existing.hitCount() + 1L;
            String fmt = candidate.formatHint() != null ? candidate.formatHint() : existing.formatHint();
            updated = new HintEntry(
                candidate.kind(),
                candidate.projectId(),
                candidate.dataset(),
                candidate.dataSource(),
                candidate.uri(),
                candidate.config(),
                ts,
                hits,
                fmt
            );
            if (exceedsEntrySizeCap(updated)) {
                return false;
            }
        }
        entries.put(key, updated);
        evictOverflowLocked();
        return true;
    }

    private void evictOverflowLocked() {
        while (entries.size() > MAX_ENTRIES) {
            HintEntry oldest = null;
            for (HintEntry candidate : entries.values()) {
                if (oldest == null || MRU_ORDER.compare(candidate, oldest) > 0) {
                    oldest = candidate;
                }
            }
            if (oldest == null) {
                break;
            }
            entries.remove(oldest.key());
        }
    }

    private List<HintEntry> snapshotMruLocked() {
        if (entries.isEmpty()) {
            return List.of();
        }
        List<HintEntry> list = new ArrayList<>(entries.values());
        list.sort(MRU_ORDER);
        return Collections.unmodifiableList(list);
    }

    private void markDirtyAndScheduleLocked() {
        dirty = true;
        scheduleDebounceLocked();
    }

    private void scheduleDebounceLocked() {
        if (hintFile == null || closed || scheduler == null || scheduledFlush != null || flushInProgress) {
            return;
        }
        scheduledFlush = scheduler.schedule(() -> {
            synchronized (lock) {
                scheduledFlush = null;
                if (closed || flushInProgress) {
                    return;
                }
                flushInProgress = true;
            }
            executeSingleFlush();
        }, debounceDelay);
    }

    /** Writes at most one dirty snapshot per callback and schedules one delayed follow-up after completion if dirtied. */
    void flushAsync() {
        if (hintFile == null) {
            return;
        }
        synchronized (lock) {
            if (closed || flushInProgress) {
                return;
            }
            flushInProgress = true;
        }
        executeSingleFlush();
    }

    private void executeSingleFlush() {
        try {
            synchronized (flushLock) {
                final List<HintEntry> snapshot;
                synchronized (lock) {
                    if (closed || dirty == false) {
                        return;
                    }
                    dirty = false;
                    snapshot = snapshotMruLocked();
                }
                if (writeAtomically(snapshot) == false) {
                    synchronized (lock) {
                        dirty = true;
                    }
                }
            }
        } finally {
            synchronized (lock) {
                flushInProgress = false;
                if (dirty && closed == false) {
                    scheduleDebounceLocked();
                }
            }
        }
    }

    @Override
    public void close() {
        final Releasable pending;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            pending = scheduledFlush;
            scheduledFlush = null;
        }
        Releasables.close(pending);
        if (hintFile == null) {
            return;
        }
        synchronized (flushLock) {
            final List<HintEntry> snapshot;
            synchronized (lock) {
                if (dirty == false) {
                    return;
                }
                dirty = false;
                snapshot = snapshotMruLocked();
            }
            if (writeAtomically(snapshot) == false) {
                synchronized (lock) {
                    dirty = true;
                }
            }
        }
    }

    private boolean writeAtomically(List<HintEntry> snapshot) {
        beforeWriteHook.run();
        Path dir = hintFile.getParent();
        Path tmp = hintFile.resolveSibling(TEMP_FILE_NAME);
        try {
            if (dir != null) {
                Files.createDirectories(dir);
            }
            byte[] payload = serializeBounded(snapshot);
            Files.write(tmp, payload);
            try {
                Files.move(tmp, hintFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, hintFile, StandardCopyOption.REPLACE_EXISTING);
            }
            warnedWrite = false;
            return true;
        } catch (IOException | RuntimeException e) {
            if (warnedWrite == false) {
                warnedWrite = true;
                logger.warn("failed to persist recent dataset hints to [{}]", hintFile, e);
            } else {
                logger.debug("failed to persist recent dataset hints to [{}]", hintFile, e);
            }
            return false;
        } finally {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException e) {
                logger.debug("failed to delete temporary recent-use hint file [{}]", tmp, e);
            }
        }
    }

    private static boolean exceedsEntrySizeCap(HintEntry entry) {
        if (rawStringLengthLowerBound(entry) > MAX_ENTRY_BYTES) {
            return true;
        }
        try {
            return serializeEntry(entry).length > MAX_ENTRY_BYTES;
        } catch (IOException e) {
            return true;
        }
    }

    private static int rawStringLengthLowerBound(HintEntry entry) {
        int len = 0;
        if (entry.dataset() != null) {
            len += entry.dataset().length();
        }
        if (entry.dataSource() != null) {
            len += entry.dataSource().length();
        }
        if (entry.uri() != null) {
            len += entry.uri().length();
        }
        if (entry.formatHint() != null) {
            len += entry.formatHint().length();
        }
        for (Map.Entry<String, Object> cfg : entry.config().entrySet()) {
            len += cfg.getKey().length();
            if (cfg.getValue() instanceof String s) {
                len += s.length();
            }
            if (len > MAX_ENTRY_BYTES) {
                return len;
            }
        }
        return len;
    }

    private static byte[] serializeBounded(List<HintEntry> snapshot) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(MAX_SERIALIZED_BYTES, snapshot.size() * 256 + 32));
        out.write(PAYLOAD_PREFIX);
        boolean first = true;
        for (HintEntry entry : snapshot) {
            byte[] entryBytes = serializeEntry(entry);
            int comma = first ? 0 : 1;
            if (out.size() + comma + entryBytes.length + PAYLOAD_SUFFIX.length > MAX_SERIALIZED_BYTES) {
                break;
            }
            if (first == false) {
                out.write(',');
            }
            out.write(entryBytes);
            first = false;
        }
        out.write(PAYLOAD_SUFFIX);
        return out.toByteArray();
    }

    private static byte[] serializeEntry(HintEntry entry) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            builder.field("kind", entry.kind().name().toLowerCase(Locale.ROOT));
            if (entry.projectId().equals(ProjectId.DEFAULT) == false) {
                builder.field("projectId", entry.projectId().id());
            }
            if (entry.dataset() != null) {
                builder.field("dataset", entry.dataset());
            }
            if (entry.dataSource() != null) {
                builder.field("dataSource", entry.dataSource());
            }
            if (entry.uri() != null) {
                builder.field("uri", entry.uri());
            }
            if (entry.config().isEmpty() == false) {
                builder.field("config", entry.config());
            }
            builder.field("lastUsedEpochMs", entry.lastUsedEpochMs());
            builder.field("hitCount", entry.hitCount());
            if (entry.formatHint() != null) {
                builder.field("formatHint", entry.formatHint());
            }
            builder.endObject();
            return BytesReference.toBytes(BytesReference.bytes(builder));
        }
    }

    private void loadFromDisk() {
        if (hintFile == null) {
            return;
        }
        cleanupStaleTemps();
        if (Files.exists(hintFile) == false) {
            logger.debug("no recent dataset hints file at [{}]; starting empty", hintFile);
            return;
        }
        try {
            if (Files.isRegularFile(hintFile) == false) {
                logger.warn("recent dataset hints path [{}] is not a regular file; ignoring", hintFile);
                return;
            }
            byte[] bytes = readBounded(hintFile);
            if (bytes.length == 0 || bytes.length > MAX_SERIALIZED_BYTES) {
                logger.warn(
                    "recent dataset hints file [{}] has invalid size [{}] bytes (expected 1..{}); ignoring",
                    hintFile,
                    bytes.length,
                    MAX_SERIALIZED_BYTES
                );
                return;
            }
            parsePayload(bytes);
        } catch (IOException | RuntimeException e) {
            synchronized (lock) {
                entries.clear();
            }
            logger.warn(
                "failed to load recent dataset hints from [{}] ([{}]); starting with empty hints",
                hintFile,
                e.getClass().getSimpleName()
            );
        }
    }

    private static byte[] readBounded(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            return in.readNBytes(MAX_SERIALIZED_BYTES + 1);
        }
    }

    private void cleanupStaleTemps() {
        Path dir = hintFile.getParent();
        if (dir == null || Files.isDirectory(dir) == false) {
            return;
        }
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*.tmp")) {
            for (Path stale : stream) {
                try {
                    Files.deleteIfExists(stale);
                } catch (IOException e) {
                    logger.debug("failed to clean stale temp hint file [{}]", stale, e);
                }
            }
        } catch (IOException e) {
            logger.debug("failed to scan stale temp hint files in [{}]", dir, e);
        }
    }

    private void parsePayload(byte[] bytes) throws IOException {
        Map<String, Object> root;
        try (
            XContentParser parser = JsonXContent.jsonXContent.createParser(
                NamedXContentRegistry.EMPTY,
                LoggingDeprecationHandler.INSTANCE,
                new ByteArrayInputStream(bytes)
            )
        ) {
            root = parser.map();
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("trailing content in recent dataset hints file");
            }
        }
        Object versionObj = root.get("version");
        if (versionObj instanceof Number == false || ((Number) versionObj).longValue() != SCHEMA_VERSION) {
            logger.warn("unsupported recent dataset hints version in [{}]; ignoring", hintFile);
            return;
        }
        Object entriesObj = root.get("entries");
        if (!(entriesObj instanceof List<?> rawList)) {
            logger.warn("missing entries array in recent dataset hints file [{}]; ignoring", hintFile);
            return;
        }
        long now = clockMillis.getAsLong();
        Map<HintKey, HintEntry> loaded = new HashMap<>();
        boolean warnedSkipped = false;
        for (Object item : rawList) {
            if (!(item instanceof Map<?, ?> rawMap)) {
                logger.warn("malformed entry in recent dataset hints file [{}]; ignoring file", hintFile);
                return;
            }
            HintEntry entry = parseEntry(rawMap, now);
            if (entry == null) {
                if (warnedSkipped == false) {
                    warnedSkipped = true;
                    logger.warn("skipped invalid or unsafe entry in recent dataset hints file [{}]", hintFile);
                }
                continue;
            }
            HintKey key = entry.key();
            HintEntry prev = loaded.get(key);
            if (prev == null || MRU_ORDER.compare(entry, prev) < 0) {
                loaded.put(key, entry);
            }
        }
        synchronized (lock) {
            entries.clear();
            entries.putAll(loaded);
            evictOverflowLocked();
        }
    }

    @Nullable
    private HintEntry parseEntry(Map<?, ?> rawMap, long now) {
        Object kindObj = rawMap.get("kind");
        Kind kind = kindObj instanceof String s ? Kind.fromWire(s) : null;
        if (kind == null) {
            return null;
        }
        Object tsObj = rawMap.get("lastUsedEpochMs");
        Object hitsObj = rawMap.get("hitCount");
        if (tsObj instanceof Number == false || hitsObj instanceof Number == false) {
            return null;
        }
        long lastUsed = Math.min(((Number) tsObj).longValue(), now);
        long hitCount = ((Number) hitsObj).longValue();
        if (hitCount < 1) {
            return null;
        }
        Object formatObj = rawMap.get("formatHint");
        if (formatObj != null && formatObj instanceof String == false) {
            return null;
        }
        String formatHint = (String) formatObj;
        Object projectObj = rawMap.get("projectId");
        ProjectId projectId;
        if (projectObj == null) {
            projectId = ProjectId.DEFAULT;
        } else if (projectObj instanceof String p && ProjectId.isValidFormatId(p)) {
            projectId = ProjectId.fromId(p);
        } else {
            return null;
        }

        if (kind == Kind.DATASET) {
            Object datasetObj = rawMap.get("dataset");
            if (!(datasetObj instanceof String ds) || ds.isBlank()) {
                return null;
            }
            String cleanFmt = formatHint == null || formatHint.isBlank() ? null : formatHint;
            HintEntry entry = new HintEntry(Kind.DATASET, projectId, ds, null, null, Map.of(), lastUsed, hitCount, cleanFmt);
            return exceedsEntrySizeCap(entry) ? null : entry;
        }

        Object uriObj = rawMap.get("uri");
        if (!(uriObj instanceof String rawUri)) {
            return null;
        }
        Object dsObj = rawMap.get("dataSource");
        if (dsObj != null && dsObj instanceof String == false) {
            return null;
        }
        Object cfgObj = rawMap.get("config");
        Map<?, ?> rawCfg = null;
        if (cfgObj != null) {
            if (!(cfgObj instanceof Map<?, ?> m)) {
                return null;
            }
            rawCfg = m;
        }
        return uriEntry(projectId, (String) dsObj, rawUri, rawCfg, lastUsed, hitCount, formatHint);
    }

    /**
     * Validates and canonicalizes an ad-hoc URI (or comma-separated path list) to
     * {@code scheme://authority/path}. Refuses any segment containing userinfo ({@code @} in
     * authority), query strings ({@code ?}), fragments ({@code #}), control characters, or
     * unparseable syntax.
     */
    @Nullable
    static String sanitizeUri(@Nullable String rawUri) {
        if (rawUri == null) {
            return null;
        }
        for (int i = 0; i < rawUri.length(); i++) {
            char c = rawUri.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                return null;
            }
        }
        String trimmed = rawUri.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        List<String> segments = GlobExpander.commaSegments(trimmed);
        if (segments.isEmpty()) {
            return null;
        }
        List<String> sanitized = new ArrayList<>(segments.size());
        for (String segment : segments) {
            String clean = sanitizeSingleUri(segment);
            if (clean == null) {
                return null;
            }
            sanitized.add(clean);
        }
        return String.join(",", sanitized);
    }

    @Nullable
    private static String sanitizeSingleUri(String rawSegment) {
        String trimmed = rawSegment.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c <= 0x20 || c == 0x7f || c == '?' || c == '#') {
                return null;
            }
        }
        int schemeSep = trimmed.indexOf("://");
        if (schemeSep <= 0) {
            return null;
        }
        int pathStart = trimmed.indexOf('/', schemeSep + 3);
        String rawAuthoritySegment = pathStart >= 0 ? trimmed.substring(schemeSep + 3, pathStart) : trimmed.substring(schemeSep + 3);
        String lowerAuthoritySegment = rawAuthoritySegment.toLowerCase(Locale.ROOT);
        if (lowerAuthoritySegment.contains("@") || lowerAuthoritySegment.contains("%40")) {
            return null;
        }
        String rawPath = pathStart >= 0 ? trimmed.substring(pathStart) : "";
        String uriForParse = pathStart >= 0 ? trimmed.substring(0, pathStart) + escapeGlobCharsInPath(rawPath) : trimmed;
        final URI parsed;
        try {
            parsed = URI.create(uriForParse);
        } catch (IllegalArgumentException e) {
            return null;
        }
        if (parsed.isOpaque()) {
            return null;
        }
        String scheme = parsed.getScheme();
        if (scheme == null || scheme.isBlank()) {
            return null;
        }
        if (parsed.getRawUserInfo() != null
            || parsed.getUserInfo() != null
            || parsed.getRawQuery() != null
            || parsed.getQuery() != null
            || parsed.getRawFragment() != null
            || parsed.getFragment() != null) {
            return null;
        }
        String authority = parsed.getRawAuthority();
        if (authority != null) {
            String lowerAuth = authority.toLowerCase(Locale.ROOT);
            if (lowerAuth.contains("@") || lowerAuth.contains("%40")) {
                return null;
            }
        } else if ("file".equalsIgnoreCase(scheme) == false) {
            return null;
        }
        String lowerRest = rawPath.toLowerCase(Locale.ROOT);
        if (lowerRest.contains("%3f") || lowerRest.contains("%23")) {
            return null;
        }
        return scheme.toLowerCase(Locale.ROOT) + "://" + (authority == null ? "" : authority) + rawPath;
    }

    /**
     * Percent-encodes safe glob characters ({@code { } [ ]}) in the path portion only so
     * {@link URI#create(String)} validates the scheme, authority, and remaining path syntax
     * without rejecting valid glob patterns like {@code *.{parquet,csv}} or {@code 2024-0[1-3]}.
     */
    private static String escapeGlobCharsInPath(String rawPath) {
        StringBuilder sb = null;
        for (int i = 0; i < rawPath.length(); i++) {
            char c = rawPath.charAt(i);
            String replacement = switch (c) {
                case '{' -> "%7B";
                case '}' -> "%7D";
                case '[' -> "%5B";
                case ']' -> "%5D";
                default -> null;
            };
            if (replacement != null) {
                if (sb == null) {
                    sb = new StringBuilder(rawPath.length() + 8);
                    sb.append(rawPath, 0, i);
                }
                sb.append(replacement);
            } else if (sb != null) {
                sb.append(c);
            }
        }
        return sb == null ? rawPath : sb.toString();
    }

    private static Set<String> normalizeSecretNames(@Nullable Set<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Set.of();
        }
        Set<String> normalized = new HashSet<>(raw.size());
        for (String name : raw) {
            if (name != null && name.isBlank() == false) {
                normalized.add(name.toLowerCase(Locale.ROOT).trim());
            }
        }
        return Set.copyOf(normalized);
    }

    private boolean isSecretKey(String lowerKey) {
        for (String secret : secretSettingNames) {
            if (lowerKey.equals(secret)
                || lowerKey.startsWith(secret + ".")
                || ("key".equals(secret) == false && lowerKey.startsWith(secret + "_"))
                || lowerKey.endsWith("." + secret)
                || lowerKey.contains("." + secret + ".")) {
                return true;
            }
        }
        return false;
    }

    @Nullable
    private Map<String, Object> sanitizeAndCopyConfig(@Nullable Map<?, ?> config) {
        if (config == null || config.isEmpty()) {
            return Map.of();
        }
        TreeMap<String, Object> safe = new TreeMap<>();
        for (Map.Entry<?, ?> entry : config.entrySet()) {
            Object rawKey = entry.getKey();
            if (rawKey == null) {
                return null;
            }
            String key = rawKey.toString();
            if (isSecretKey(key.toLowerCase(Locale.ROOT).trim())) {
                return null;
            }
            Object val = entry.getValue();
            if (val instanceof SecureString) {
                return null;
            }
            Object normalized = val;
            if (val instanceof String s) {
                String lower = s.toLowerCase(Locale.ROOT);
                if (s.indexOf('?') >= 0
                    || s.indexOf('#') >= 0
                    || lower.contains("%3f")
                    || lower.contains("%23")
                    || ((s.contains("//") || (s.contains("@") && s.contains(":"))) && sanitizeUri(s) == null)) {
                    return null;
                }
            } else if (val instanceof Number) {
                normalized = normalizeNumericOption(val);
                if (normalized == null) {
                    return null;
                }
            } else if (val != null && (val instanceof Boolean) == false) {
                return null;
            }
            safe.put(key, normalized);
        }
        return Collections.unmodifiableMap(safe);
    }

    @Nullable
    private static Object normalizeNumericOption(@Nullable Object val) {
        if (val instanceof Number == false) {
            return val;
        }
        if (val instanceof Byte || val instanceof Short || val instanceof Integer || val instanceof Long) {
            return ((Number) val).longValue();
        }
        if (val instanceof Float f) {
            if (Float.isFinite(f) == false) {
                return null;
            }
            double d = f.doubleValue();
            return d == 0.0d ? 0.0d : d;
        }
        if (val instanceof Double d) {
            if (Double.isFinite(d) == false) {
                return null;
            }
            return d == 0.0d ? 0.0d : d;
        }
        // Reject other Number subtypes (e.g. BigInteger, BigDecimal) without a canonical JSON round-trip type.
        return null;
    }
}
