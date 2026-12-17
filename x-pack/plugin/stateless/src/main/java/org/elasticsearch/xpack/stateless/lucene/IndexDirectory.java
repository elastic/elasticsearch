/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.lucene;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MemorySegmentAccessInput;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.blobcache.common.BlobCacheBufferedIndexInput;
import org.elasticsearch.common.lucene.store.FilterIndexOutput;
import org.elasticsearch.common.util.concurrent.ReleasableLock;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.DirectAccessInput;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.ByteSizeDirectory;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.NoHardLinksDirectory;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.SelfAccountingIndexInput;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.StoreMetrics;
import org.elasticsearch.index.store.StoreMetricsIndexInput;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.store.IndexInputUtils;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.lang.ref.Reference;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import static org.elasticsearch.blobcache.BlobCacheUtils.ensureSeek;
import static org.elasticsearch.blobcache.BlobCacheUtils.ensureSlice;
import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.index.store.Store.CORRUPTED_MARKER_NAME_PREFIX;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit.isGenerationalFile;

public class IndexDirectory extends ByteSizeDirectory implements NoHardLinksDirectory {

    private static final Logger logger = LogManager.getLogger(IndexDirectory.class);

    /**
     * An {@link IOContext.FileOpenHint} that instructs {@link #openInput} to prefer reading from local disk even for files that have
     * already been uploaded to the object store. Passed by
     * {@link org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit} to serve BCC chunk requests directly from the
     * indexing node's local disk during the search-tier notification window.
     * We should not rely on the cache having this filled, the indexing node's cache is for indexing, not for serving VBCCs to search.
     */
    public enum PreferLocalHint implements IOContext.FileOpenHint {
        INSTANCE
    }

    /// Records the duration of `close()` of a local input opened via [PreferLocalHint] in the shard's [LocalFileCloseTracker.ShardStats].
    private static final class TimedCloseIndexInput extends FilterIndexInput {
        private final LocalFileCloseTracker.ShardStats closeStats;

        TimedCloseIndexInput(IndexInput in, LocalFileCloseTracker.ShardStats closeStats) {
            super("timed-close(" + in + ')', in);
            this.closeStats = closeStats;
        }

        @Override
        public void close() throws IOException {
            final long startNanos = System.nanoTime();
            try {
                super.close();
            } finally {
                closeStats.record(System.nanoTime() - startNanos);
            }
        }
    }

    /**
     * Directory used to access files stored in the object store through the shared cache. Once a commit is uploaded to the object store,
     * its files should be accessed using this cache directory.
     */
    private final IndexBlobStoreCacheDirectory cacheDirectory;

    /**
     * A callback to invoke when a generational file is deleted (by Lucene). It is used for
     * ref-counting their associated BCC blobs.
     */
    @Nullable
    private final BiConsumer<ShardId, String> onGenerationalFileDeletion;

    /**
     * A supplier of the last committed {@link SegmentInfos}. It is used to try to open committed segment info files from engine memory.
     */
    private Supplier<SegmentInfos> lastCommittedSegmentInfosSupplier = () -> null;

    /**
     * Map of files created on disk by the indexing shard. A reference {@link LocalFileRef} to this file is kept in the map until the file
     * is deleted by Lucene. The reference to the file can be used to know if the file can be read locally and if so allows to incRef/decRef
     * the reference to hold the file for the time to execute a read operation.
     */
    private final Map<String, LocalFileRef> localFiles = new HashMap<>();

    /**
     * Whether to read segment info from memory when possible.
     */
    private final boolean readSiFromMemoryIfPossible;

    /**
     * RW locks used to update files and commits
     */
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final ReleasableLock writeLock = new ReleasableLock(lock.writeLock());
    private final ReleasableLock readLock = new ReleasableLock(lock.readLock());

    /**
     * An estimation of local non-uploaded files on disk. It does not include deleted files.
     */
    private final AtomicLong estimatedSize = new AtomicLong();

    private final SetOnce<String> recoveryCommitMetadataNodeEphemeralId = new SetOnce<>();
    private final SetOnce<Long> recoveryCommitTranslogRecoveryStartFile = new SetOnce<>();

    private long lastGeneration = -1;

    /// How long closing local index inputs takes on this shard, see [LocalFileCloseTracker].
    private final LocalFileCloseTracker.ShardStats localFileCloseStats;

    public IndexDirectory(
        Directory in,
        IndexBlobStoreCacheDirectory cacheDirectory,
        @Nullable BiConsumer<ShardId, String> onGenerationalFileDeletion,
        boolean readSiFromMemoryIfPossible
    ) {
        this(in, cacheDirectory, onGenerationalFileDeletion, readSiFromMemoryIfPossible, LocalFileCloseTracker.NOOP);
    }

    public IndexDirectory(
        Directory in,
        IndexBlobStoreCacheDirectory cacheDirectory,
        @Nullable BiConsumer<ShardId, String> onGenerationalFileDeletion,
        boolean readSiFromMemoryIfPossible,
        LocalFileCloseTracker localFileCloseTracker
    ) {
        super(in);
        this.cacheDirectory = Objects.requireNonNull(cacheDirectory);
        this.onGenerationalFileDeletion = onGenerationalFileDeletion;
        this.readSiFromMemoryIfPossible = readSiFromMemoryIfPossible;
        this.localFileCloseStats = localFileCloseTracker.newShardStats();
    }

    public LocalFileCloseTracker.ShardStats localFileCloseStats() {
        return localFileCloseStats;
    }

    @Override
    public String[] listAll() throws IOException {
        final String[] localFiles;
        try (var ignored = readLock.acquire()) {
            if (this.localFiles.isEmpty()) {
                // we haven't written anything yet, fallback on the empty directory
                return EmptyDirectory.INSTANCE.listAll();
            }
            // under lock since rename() is a two-step operation
            localFiles = this.localFiles.keySet().toArray(String[]::new);
        }
        Arrays.sort(localFiles);
        return localFiles;
    }

    @Override
    public long fileLength(String name) throws IOException {
        if (cacheDirectory.containsFile(name) == false) {
            LocalFileRef localFile;
            try (var ignored = readLock.acquire()) {
                localFile = localFiles.get(name);
            }
            if (localFile != null && localFile.tryIncRefNotUploaded()) {
                try {
                    return super.fileLength(name);
                } finally {
                    localFile.decRef();
                }
            }
        }
        return cacheDirectory.fileLength(name);
    }

    @Override
    public long estimateSizeInBytes() {
        // size is equal to the sum of local non-uploaded files on disk
        return estimatedSize.get();
    }

    @Override
    public long estimateDataSetSizeInBytes() {
        // data set size is equal to the size of the last commit uploaded to the object store
        return cacheDirectory.estimateDataSetSizeInBytes();
    }

    @Override
    public IndexOutput createOutput(final String name, final IOContext context) throws IOException {
        var output = localFile(super.createOutput(name, context));
        // When we serialize SegmentInfo files, we want to guarantee that the maps of strings are serialized in a deterministic order so
        // that we can return the same byte representation when reading the SegmentFile from memory.
        if (IndexFileNames.matchesExtension(name, LuceneFilesExtensions.SI.getExtension())) {
            return makeMapOfStringSerializationDeterministic(output);
        }
        return output;
    }

    /**
     * Ensure that the map serialized through the returned {@code IndexOutput} have their keys serialized in their natural order.
     *
     * @param output the {@code IndexOutput} to decorate
     * @return an {@code IndexOutput} that make the serialization of the map of strings deterministic.
     */
    private IndexOutput makeMapOfStringSerializationDeterministic(IndexOutput output) {
        return new FilterIndexOutput("si-stable-map-serializer", output) {

            @Override
            public void writeMapOfStrings(Map<String, String> map) throws IOException {
                super.writeMapOfStrings(new TreeMap<>(map));
            }
        };
    }

    @Override
    public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException {
        return localFile(super.createTempOutput(prefix, suffix, context));
    }

    private IndexOutput localFile(IndexOutput output) throws IOException {
        boolean success = false;
        try {
            final String name = output.getName();
            try (var ignored = writeLock.acquire()) {
                if (localFiles.putIfAbsent(name, new LocalFileRef(name)) != null) {
                    assert false : "directory did not check for file already existing";
                    throw new FileAlreadyExistsException("Local file [" + name + "] already exists");
                }
            }
            logger.trace("{} local file [{}] created", cacheDirectory.getShardId(), name);
            output = new BytesSizeIndexOutput(output, estimatedSize::addAndGet);
            success = true;
            return output;
        } finally {
            if (success == false) {
                IOUtils.close(output);
            }
        }
    }

    @Override
    public IndexInput openInput(String name, IOContext context) throws IOException {
        boolean preferLocal = context.hints().contains(PreferLocalHint.INSTANCE);
        if (preferLocal == false) {
            context = maybeAddStatelessAdviceHint(name, context);
        }

        // Enter the local-disk path if the file has not yet been uploaded (normal path) or if the caller
        // explicitly requests local disk via PreferLocalHint (e.g. VirtualBatchedCompoundCommit serving BCC
        // chunk requests during the search-tier notification window, where even uploaded files must be read
        // from local disk instead of the blob-store cache).
        if (preferLocal || cacheDirectory.containsFile(name) == false) {
            LocalFileRef localFile;
            try (var ignored = readLock.acquire()) {
                localFile = localFiles.get(name);
            }
            if (localFile != null && (preferLocal ? localFile.tryIncRef() : localFile.tryIncRefNotUploaded())) {
                try {
                    if (preferLocal) {
                        return new TimedCloseIndexInput(super.openInput(name, context), localFileCloseStats);
                    }
                    // Index inputs opened with READONCE IO context are expected to be read and closed within the same thread
                    // (see https://github.com/apache/lucene/pull/13535). This is not the case for ReopeningIndexInput that can be closed
                    // by the uploading thread. A plain DEFAULT context would map the file in a shared arena, whose close is a handshake
                    // with every live JVM thread; the StreamRead hint makes the hybrid directory read the file through NIO instead.
                    var ctx = context == IOContext.READONCE ? IOContext.DEFAULT.withHints(Store.StreamRead.INSTANCE) : context;
                    return new ReopeningIndexInput(name, context, super.openInput(name, ctx), localFile, localFileCloseStats);
                } finally {
                    localFile.decRef();
                }
            }
        }

        if (readSiFromMemoryIfPossible && isSegmentInfoFile(name)) {
            // If the requested input is for a SegmentInfo which is part of the last committed segment info files, we can read it directly
            // from memory and avoid a most costly access.
            Optional<IndexInput> inputFromMemory = openSegmentInfoInputFromMemory(name, context);
            if (inputFromMemory.isPresent()) {
                return inputFromMemory.get();
            }
        }

        return cacheDirectory.openInput(name, context);
    }

    /**
     * Acquires a reference to a local file via {@link LocalFileRef#tryIncRef()}, keeping it on disk even after
     * {@link LocalFileRef#markAsUploaded()} has been called. Returns a no-op {@link Releasable} if the file is not locally available
     * (e.g. it was from an older BCC and has already been freed from disk). The caller must close the returned {@link Releasable} when
     * the local file is no longer needed.
     */
    public Releasable tryAcquireLocalFileRef(String name) {
        LocalFileRef ref;
        try (var ignored = readLock.acquire()) {
            ref = localFiles.get(name);
        }
        if (ref != null && ref.tryIncRef()) {
            return ref::decRef;
        }
        return () -> {};
    }

    /**
     * Appends a {@link StatelessAdviceHint} to the IOContext for file types that have been validated
     * for MADV_RANDOM on the indexing tier. Currently supports stored fields data files (.fdt).
     */
    static IOContext maybeAddStatelessAdviceHint(String name, IOContext context) {
        var ext = IndexFileNames.getExtension(name);
        if (LuceneFilesExtensions.FDT.getExtension().equals(ext) && context.hints().contains(DataAccessHint.RANDOM)) {
            var existingHints = context.hints();
            var allHints = new IOContext.FileOpenHint[existingHints.size() + 1];
            int i = 0;
            for (var hint : existingHints) {
                allHints[i++] = hint;
            }
            allHints[i] = StatelessAdviceHint.STORED_FIELDS;
            return context.withHints(allHints);
        }
        return context;
    }

    @Override
    public void rename(String source, String dest) throws IOException {
        try (var ignored = writeLock.acquire()) {
            var localFile = localFiles.get(source);
            // Lucene only renames pending_segments_N files before finishing the commit so the file should exist on disk
            if (localFile != null && localFile.tryIncRef()) {
                try {
                    if (localFiles.containsKey(dest)) {
                        throw new FileAlreadyExistsException("Local file [" + dest + "] already exists");
                    }
                    super.rename(source, dest);
                    localFiles.put(dest, localFile);
                    localFile.renameTo(dest);
                    localFiles.remove(source);
                } finally {
                    localFile.decRef();
                }
            } else {
                throw new NoSuchFileException(source);
            }
        }
    }

    @Override
    public void deleteFile(String name) throws IOException {
        LocalFileRef localFile;
        try (var ignored = writeLock.acquire()) {
            localFile = localFiles.remove(name);
        }
        if (localFile == null) {
            if (EmptyDirectory.INSTANCE.getSegmentsFileName().equals(name) == false) {
                throw new FileNotFoundException(name);
            }
            return;
        }
        localFile.markAsDeleted();
        if (onGenerationalFileDeletion != null && isGenerationalFile(name)) {
            onGenerationalFileDeletion.accept(cacheDirectory.getShardId(), name);
        }
    }

    private Set<String> localFiles() {
        try (var ignored = readLock.acquire()) {
            return Set.copyOf(localFiles.keySet());
        }
    }

    public void sync(Collection<String> names) {
        // noop, data on local drive need not be safely persisted
    }

    @Override
    public void syncMetaData() {
        // noop, data on local drive need not be safely persisted
    }

    @Override
    public void close() throws IOException {
        try {
            final String[] files = listAll();
            for (String file : files) {
                if (file.startsWith(CORRUPTED_MARKER_NAME_PREFIX)) {
                    cacheDirectory.forceEvict();
                    break;
                }
            }
        } finally {
            IOUtils.close(cacheDirectory, super::close);
        }
    }

    /**
     * Inject a Supplier that allows access to the committed segment info files held in memory.
     * @param lastCommittedSegmentInfosSupplier the supplier
     */
    public void setLastCommittedSegmentInfosSupplier(Supplier<SegmentInfos> lastCommittedSegmentInfosSupplier) {
        this.lastCommittedSegmentInfosSupplier = lastCommittedSegmentInfosSupplier;
    }

    /**
     * Tries to open a segment info file from the committed segment info files, which are loaded in the engine memory.
     *
     * @param filename the name of the file to open
     * @param context the IOContext
     * @return an {@code Optional<IndexInput>} containing the input if it can be read from memory, otherwise
     * {@code Optional.empty()}
     */
    final Optional<IndexInput> openSegmentInfoInputFromMemory(String filename, IOContext context) {
        assert isSegmentInfoFile(filename);

        final var segmentInfos = lastCommittedSegmentInfosSupplier.get();

        if (segmentInfos != null) {

            var mayBeSi = findSegmentInfo(segmentInfos, filename);

            if (mayBeSi.isPresent()) {
                final var si = mayBeSi.get();
                assert si.files().contains(filename) : filename + " si must contain itself, since it is committed and written";

                // The order in which the map fields from SegmentInfo are serialized by default is non-deterministic and rely on the map
                // order. To ensure that we have the same byte order when the bytes are returned from memory or from the disk we need
                // to make that order deterministic.
                Directory memDir = new FilterDirectory(new ByteBuffersDirectory()) {
                    @Override
                    public IndexOutput createOutput(String name, IOContext context) throws IOException {
                        return makeMapOfStringSerializationDeterministic(in.createOutput(name, context));
                    }
                };

                try {
                    final var codec = si.getCodec();
                    codec.segmentInfoFormat().write(memDir, si, context);

                    IndexInput input = new FilterIndexInput("si_mem(" + filename + ')', memDir.openInput(filename, context)) {
                        final AtomicBoolean closed = new AtomicBoolean();

                        @Override
                        public void close() throws IOException {
                            if (closed.compareAndSet(false, true)) {
                                super.close();
                                IOUtils.close(memDir);
                            }
                        }
                    };

                    logger.trace(
                        "{} opening input for segment info file {} from memory with file pointer {} and length {}",
                        cacheDirectory.getShardId(),
                        filename,
                        input.getFilePointer(),
                        input.length()
                    );
                    return Optional.of(input);

                } catch (IOException | RuntimeException e) {
                    var generation = IndexFileNames.parseGeneration(filename);
                    logger.warn(Strings.format("Exception while reading %s (generation: %d) from memory: ", filename, generation), e);
                    IOUtils.closeWhileHandlingException(memDir);
                }
            }
        }
        return Optional.empty();
    }

    private static boolean isSegmentInfoFile(String filename) {
        return IndexFileNames.matchesExtension(filename, LuceneFilesExtensions.SI.getExtension());
    }

    /**
     * Returns the segment info for the specified file, if it exists in the {@code SegmentInfos}.
     *
     * @param segmentInfos the {@code SegmentInfos}
     * @param filename the segment info filename
     * @return an {@code Optional<SegmentInfo>} containing the segment info if present in the {@code SegmentInfos}, otherwise
     * {@code Optional.empty()}
     */
    private static Optional<SegmentInfo> findSegmentInfo(SegmentInfos segmentInfos, String filename) {
        final var withoutExtension = IndexFileNames.stripExtension(filename);
        for (int i = 0, m = segmentInfos.size(); i < m; i++) {
            final var si = segmentInfos.info(i).info;
            if (Objects.equals(si.name, withoutExtension)) {
                return Optional.of(si);
            }
        }
        return Optional.empty();
    }

    public IndexBlobStoreCacheDirectory getBlobStoreCacheDirectory() {
        return cacheDirectory;
    }

    public void updateCommit(
        long lastUploadedGeneration,
        long dataSizeInBytes,
        Set<String> uploadedFiles,
        Map<String, BlobFileRanges> blobFileRanges
    ) {
        try (var ignored = writeLock.acquire()) {
            // retaining files will not work if we receive files out of order.
            // StatelessCommitService however promises to only call this in commit generation order.
            assert lastUploadedGeneration >= lastGeneration : "out of order generation " + lastUploadedGeneration + " < " + lastGeneration;
            lastGeneration = lastUploadedGeneration;
            assert blobFileRanges.keySet().containsAll(uploadedFiles);

            cacheDirectory.updateMetadata(blobFileRanges, dataSizeInBytes);
            uploadedFiles.forEach(file -> {
                var localFile = localFiles.get(file);
                if (localFile != null) {
                    localFile.markAsUploaded();
                }
            });
        }
        if (cacheDirectory.getCacheService().isEvictObsoleteRegionsEnabled()) {
            cacheDirectory.maybeScheduleObsoleteRegionsEviction(this::localFiles);
        }
    }

    /**
     * Updates the metadata required for recovery operations. This method is invoked prior to the recovery process
     * to ensure that all necessary information is available for replaying operations from the transaction log (translog) if needed.
     */
    public void updateRecoveryCommit(
        long generation,
        String nodeEphemeralId,
        long translogRecoveryStartFile,
        long dataSetSizeInBytes,
        Map<String, BlobFileRanges> blobFileRanges
    ) {
        recoveryCommitMetadataNodeEphemeralId.set(nodeEphemeralId);
        recoveryCommitTranslogRecoveryStartFile.set(translogRecoveryStartFile);
        try (var ignored = writeLock.acquire()) {
            assert localFiles.isEmpty();
            blobFileRanges.keySet().forEach(file -> localFiles.putIfAbsent(file, new LocalFileRef(file) {
                @Override
                protected void closeInternal() {
                    // skipping deletion, the file was not created locally
                }
            }));
            updateCommit(generation, dataSetSizeInBytes, blobFileRanges.keySet(), blobFileRanges);
        }
    }

    public Optional<String> getRecoveryCommitMetadataNodeEphemeralId() {
        String nodeEphemeralId = recoveryCommitMetadataNodeEphemeralId.get();
        if (nodeEphemeralId != null && nodeEphemeralId.isEmpty() == false) {
            return Optional.of(nodeEphemeralId);
        }
        return Optional.empty();
    }

    public long getTranslogRecoveryStartFile() {
        Long translogRecoveryStartFile = recoveryCommitTranslogRecoveryStartFile.get();
        return translogRecoveryStartFile != null ? translogRecoveryStartFile : 0;
    }

    public static IndexDirectory unwrapDirectory(final Directory directory) {
        Directory dir = directory;
        while (dir != null) {
            if (dir instanceof IndexDirectory indexDirectory) {
                return indexDirectory;
            } else if (dir instanceof FilterDirectory) {
                dir = ((FilterDirectory) dir).getDelegate();
            } else {
                dir = null;
            }
        }
        var e = new IllegalStateException(directory.getClass() + " cannot be unwrapped as " + IndexDirectory.class);
        assert false : e;
        throw e;
    }

    class LocalFileRef extends AbstractRefCounted {

        /**
         * Flag to indicate if the file has been deleted by Lucene
         */
        private final AtomicBoolean deleted = new AtomicBoolean();

        /**
         * Flag to indicate if the file has been uploaded to the object store
         */
        private final AtomicBoolean uploaded = new AtomicBoolean();

        /**
         * Used to decRef() the local file reference only once, either when Lucene deletes a file or when the file is uploaded
         */
        private final AtomicBoolean removeOnce = new AtomicBoolean();

        /**
         * Listeners to be completed once the file is uploaded to the object store. This is used to force the reopening of inputs.
         */
        private Set<ReopeningIndexInput> listeners = null;

        /**
         * Flag to indicate if listeners have been completed
         */
        private boolean completed = false;

        /**
         * File name to use when deleting the file on filesystem (pending_segments_N files are renamed before commit)
         */
        private volatile String name;

        LocalFileRef(String name) {
            this.name = Objects.requireNonNull(name);
        }

        private void renameTo(String name) {
            if (deleted.get() || removeOnce.get()) {
                throw new IllegalStateException(
                    "Cannot rename file ["
                        + this.name
                        + "] to ["
                        + name
                        + "]: "
                        + (deleted.get() ? " file is deleted" : "file is marked as uploaded")
                );
            }
            this.name = name;
        }

        private void decRefOnce() {
            if (removeOnce.compareAndSet(false, true)) {
                decRef();
            }
        }

        public void markAsDeleted() throws FileNotFoundException {
            if (deleted.compareAndSet(false, true) == false) {
                throw new FileNotFoundException(name);
            }
            logger.trace("{} {} local file is marked as deleted", cacheDirectory.getShardId(), name);
            decRefOnce();
        }

        public void markAsUploaded() {
            if (uploaded.compareAndSet(false, true)) {
                logger.trace("{} {} local file is marked as uploaded", cacheDirectory.getShardId(), name);
                completeListeners();
                decRefOnce();
            }
        }

        /**
         * Adds a {@link ReopeningIndexInput} that will be reopened once the local file has been uploaded to the object store
         */
        private void addListener(ReopeningIndexInput input) {
            boolean completeNow = false;
            synchronized (this) {
                if (completed == false) {
                    if (listeners == null) {
                        listeners = new HashSet<>();
                    }
                    var added = listeners.add(input);
                    assert added : "listener already exists: " + input;
                } else {
                    assert listeners == null;
                    completeNow = true;
                }
            }
            if (completeNow) {
                assert assertEmptyListeners();
                reopenIndexInput(input);
            }
        }

        /**
         * Removes a {@link ReopeningIndexInput} from the set of upload listeners
         */
        private void removeListener(ReopeningIndexInput input) {
            synchronized (this) {
                assert listeners != null || completed;
                if (completed == false) {
                    var removed = listeners.remove(input);
                    assert removed : "listener not found: " + input;
                    if (listeners.isEmpty()) {
                        listeners = null;
                    }
                }
            }
        }

        private void completeListeners() {
            Set<ReopeningIndexInput> listenersToComplete = Set.of();
            synchronized (this) {
                assert completed == false : "listeners already completed";
                if (listeners != null) {
                    listenersToComplete = listeners;
                    listeners = null;
                }
                completed = true;
            }
            listenersToComplete.forEach(this::reopenIndexInput);
        }

        private void reopenIndexInput(ReopeningIndexInput input) {
            try {
                input.reopenInputFromCache();
            } catch (Exception e) {
                assert false : e;
                logger.warn(() -> format("%s unexpected exception when reopening %s", cacheDirectory.getShardId(), input), e);
            }
        }

        private boolean assertEmptyListeners() {
            synchronized (this) {
                assert listeners == null : listeners;
            }
            return true;
        }

        public boolean isUploaded() {
            return uploaded.get();
        }

        /**
         * Tries to increment the refCount of the local file only if the file is not marked as uploaded yet.
         */
        public boolean tryIncRefNotUploaded() {
            if (isUploaded()) {
                return false;
            }
            return tryIncRef();
        }

        @Override
        protected void closeInternal() {
            assert assertEmptyListeners();
            final String name = this.name;
            long length = -1L;
            try {
                length = in.fileLength(name);
                logger.trace("{} deleting file {} ({} bytes) from disk", cacheDirectory.getShardId(), name, length);
                in.deleteFile(name);

                var size = estimatedSize.addAndGet(-length);
                assert size >= 0L : "directory estimated size cannot be negative: " + size;
            } catch (IOException e) {
                String lengthAsString = (length == -1L ? "unknown" : String.valueOf(length));
                logger.warn(
                    () -> format(
                        "%s unable to delete local file [%s] of %s bytes size from disk (the file may or may not still exist on disk), "
                            + "directory size will probably now diverge from real directory disk usage",
                        cacheDirectory.getShardId(),
                        name,
                        lengthAsString
                    ),
                    e
                );
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public String toString() {
            return "LocalFileRef [name=" + name + ", uploaded=" + uploaded.get() + ", deleted=" + deleted.get() + ']';
        }
    }

    /**
     * IndexInput that reads bytes from another IndexInput by incRef/decRef a {@link RefCounted} before every read/clone/slice operation. If
     * the {@link RefCounted} does not allow incrementing the ref, then {@link ReopeningIndexInput} will reopen the IndexInput from the
     * cache directory. When it reopens an IndexInput it takes care of restoring the position in the file as well as the clone or slice
     * state.
     * <p>
     * Because {@link #reopenInputFromCache()} may swap and close the delegate at any time, direct access to the delegate's memory is
     * exposed through {@link DirectAccessInput}, whose segments are scoped to a single callback, rather than through Lucene's
     * {@link MemorySegmentAccessInput}, whose segments must remain valid until the input is closed.
     */
    class ReopeningIndexInput extends BlobCacheBufferedIndexInput implements DirectAccessInput, SelfAccountingIndexInput {

        private final String name;
        private final IOContext context;
        private final LocalFileRef localFile;

        private final String sliceDescription;
        private final long sliceOffset;
        private final long sliceLength;

        private volatile Delegate delegate;
        /**
         * Where to account the bytes this input reads, whether from the local copy or through the cache.
         */
        private PluggableDirectoryMetricsHolder<StoreMetrics> storeMetrics = StoreMetrics.NOOP_HOLDER;
        private boolean closed;
        private boolean clone;
        private long position;

        ReopeningIndexInput(
            String name,
            IOContext context,
            IndexInput delegate,
            LocalFileRef localFile,
            LocalFileCloseTracker.ShardStats closeStats
        ) {
            this(name, delegate.length(), context, localFile, new LocalDelegate(name, delegate, localFile, closeStats), null, 0L, 0L);
            localFile.addListener(this);
        }

        private ReopeningIndexInput(
            String name,
            long length,
            IOContext context,
            LocalFileRef localFile,
            Delegate delegate,
            String sliceDescription,
            long sliceOffset,
            long sliceLength
        ) {
            super("reopening(" + name + ')', BlobCacheBufferedIndexInput.BUFFER_SIZE, length);
            this.name = name;
            this.context = context;
            this.localFile = localFile;
            this.sliceDescription = sliceDescription;
            this.sliceOffset = sliceOffset;
            this.sliceLength = sliceLength;
            this.delegate = delegate;
        }

        /**
         * Base class for all delegate implementations
         */
        abstract static class Delegate extends FilterIndexInput implements RefCounted {

            protected final AtomicBoolean closed;
            private final boolean cached;

            private Delegate(String name, boolean cached, IndexInput input) {
                super("delegate(" + name + ')', input);
                this.closed = new AtomicBoolean(false);
                this.cached = cached;
            }

            public final boolean isCached() {
                return cached;
            }
        }

        /**
         * A delegate implementation that allows reading from a local file on disk.
         * <p>
         * The delegate is a {@link RefCounted} object that holds a ref on a {@link LocalFileRef} until the delegate is fully released. This
         * is useful to know which files on disk are really opened for reading. It also allows to keep a more accurate estimate of the
         * directory total size, and having the file apparent in the directory folder can be useful for debugging purpose too.
         * </p>
         * <p>
         * For example, during merges Lucene might delete a local file using {@link #deleteFile(String)} and continue to read from it. By
         * holding a ref on the {@link LocalFileRef}, the file remains in the directory folder on disk until the {@link LocalDelegate} is
         * fully released. This specific bug has been fixed in Lucene 9.11.0 (https://github.com/apache/lucene/pull/13017) so we might want
         * to revisit this.
         * </p>
         * <p>
         * When the local file is uploaded to the object store, the {@link LocalFileRef} calls back the {@link ReopeningIndexInput}
         * instances to reopen them from the cache. This will close the {@link LocalDelegate}, which in turn will release the local file
         * and will allow its deletion from the disk.
         * </p>
         * Clones and slices of {@link LocalDelegate} work a bit differently and do not hold a ref on the {@link LocalFileRef}. Instead,
         * they hold a ref on the parent {@link LocalDelegate} itself (ie, the original index input) and only for the time of executing an
         * operation. If the parent has been released, then the clones and slices should be reopened from the cache.
         */
        private static class LocalDelegate extends Delegate {

            private final String name;
            private final LocalFileRef localFile;
            private final AbstractRefCounted refCounted;

            private LocalDelegate(String name, IndexInput input, LocalFileRef localFile, LocalFileCloseTracker.ShardStats closeStats) {
                super("local(" + name + ')', false, input);
                this.name = Objects.requireNonNull(name);
                this.localFile = Objects.requireNonNull(localFile);
                this.localFile.incRef(); // Do we need to revisit this? It is fixed in Lucene (https://github.com/apache/lucene/pull/13017)
                this.refCounted = AbstractRefCounted.of(() -> {
                    try {
                        // this is the close of the local input: a channel close for NIO, a shared-arena close handshake for mmap
                        final long startNanos = System.nanoTime();
                        try {
                            super.close();
                        } catch (IOException e) {
                            assert false : e;
                            throw new UncheckedIOException(e);
                        } finally {
                            closeStats.record(System.nanoTime() - startNanos);
                        }
                    } finally {
                        localFile.decRef();
                    }
                });
            }

            @Override
            public void incRef() {
                refCounted.incRef();
            }

            @Override
            public boolean tryIncRef() {
                if (localFile.isUploaded()) {
                    // the file is uploaded, use the cached delegate
                    return false;
                }
                return refCounted.tryIncRef();
            }

            @Override
            public boolean decRef() {
                return refCounted.decRef();
            }

            @Override
            public boolean hasReferences() {
                return refCounted.hasReferences();
            }

            @Override
            public void close() {
                if (closed.compareAndSet(false, true)) {
                    refCounted.decRef();
                }
            }

            @Override
            public IndexInput slice(String sliceDescription, long sliceOffset, long sliceLength) throws IOException {
                return new Clone(in.slice(sliceDescription, sliceOffset, sliceLength), this);
            }

            @Override
            public IndexInput clone() {
                return new Clone(in.clone(), this);
            }

            @Override
            public String toString() {
                return "LocalDelegate [input=" + in + ", refCount=" + refCounted.refCount() + ", localFile=" + localFile + ']';
            }

            /**
             * Clone or slice of a {@link LocalDelegate}.
             * <p>
             * Clones and slices try to increment/decrement a reference on the original index input before executing an operation.
             * </p>
             */
            private static class Clone extends Delegate {

                private final LocalDelegate parent;

                private Clone(IndexInput input, LocalDelegate parent) {
                    super("clone(local(" + parent.name + "))", false, input);
                    this.parent = Objects.requireNonNull(parent);
                }

                @Override
                public void incRef() {
                    parent.incRef();
                }

                @Override
                public boolean tryIncRef() {
                    return parent.tryIncRef();
                }

                @Override
                public boolean decRef() {
                    return parent.decRef();
                }

                @Override
                public boolean hasReferences() {
                    return parent.hasReferences();
                }

                @Override
                public void close() throws IOException {
                    // clones are not closed and should not close the index input,
                    // the parent will close the original index input
                }

                @Override
                public IndexInput slice(String sliceDescription, long sliceOffset, long sliceLength) throws IOException {
                    return new Clone(in.slice(sliceDescription, sliceOffset, sliceLength), parent);
                }

                @Override
                public IndexInput clone() {
                    return new Clone(in.clone(), parent);
                }

                @Override
                public String toString() {
                    return "Clone of LocalDelegate [input=" + in + ", parent=" + parent + ']';
                }
            }
        }

        /**
         * A delegate implementation that allows reading from the cache.
         */
        private static class CachedDelegate extends Delegate {

            private final boolean clone;

            private CachedDelegate(String name, IndexInput input, boolean clone) {
                super("cached(" + name + ')', true, input);
                assert FilterIndexInput.unwrap(input) instanceof BlobCacheIndexInput : input;
                this.clone = clone;
            }

            @Override
            public void incRef() {
                throw new UnsupportedOperationException("incRef is not supported");
            }

            @Override
            public boolean tryIncRef() {
                throw new UnsupportedOperationException("tryIncRef is not supported");
            }

            @Override
            public boolean decRef() {
                throw new UnsupportedOperationException("decRef is not supported");
            }

            @Override
            public boolean hasReferences() {
                throw new UnsupportedOperationException("hasReferences is not supported");
            }

            @Override
            public void close() throws IOException {
                if (closed.compareAndSet(false, true)) {
                    if (clone == false) {
                        super.close();
                    }
                }
            }

            @Override
            public IndexInput clone() {
                throw new UnsupportedOperationException("Cloning is not supported, clone the delegate input instead");
            }

            @Override
            public String toString() {
                return "CachedDelegate [input=" + in + ", clone=" + clone + ']';
            }
        }

        /**
         * Executes the checked function using the local file input if the file is available on disk and not yet uploaded. Otherwise,
         * reopens the current {@link ReopeningIndexInput} from cache and executes the checked function using the cached input.
         */
        private <T> T executeLocallyOrReopen(CheckedFunction<Delegate, T, IOException> fn) throws IOException {
            var currentDelegate = delegate;
            if (currentDelegate.isCached()) {
                return fn.apply(currentDelegate);
            }
            synchronized (this) {
                currentDelegate = delegate;
                if (currentDelegate.isCached() == false) {
                    if (currentDelegate.tryIncRef()) {
                        try {
                            return fn.apply(currentDelegate);
                        } finally {
                            currentDelegate.decRef();
                        }
                    }
                }
            }
            return fn.apply(reopenInputFromCache());
        }

        Delegate getDelegate() {
            return delegate;
        }

        @Override
        public synchronized void close() throws IOException {
            if (closed == false && clone == false) {
                localFile.removeListener(this);
                delegate.close();
            }
            closed = true;
        }

        @Override
        protected void seekInternal(long pos) throws IOException {
            executeLocallyOrReopen(current -> {
                ensureSeek(pos, current);
                current.seek(pos);
                position = pos;
                return null;
            });
        }

        @Override
        public void accountBytesReadTo(PluggableDirectoryMetricsHolder<StoreMetrics> holder) {
            this.storeMetrics = holder;
        }

        /**
         * Passes the holder on to an input that escapes this one, so that reads through it are accounted to the same
         * place. A clone of a fully buffered input is a plain byte array input, which cannot account for itself.
         */
        private IndexInput accountBytesRead(IndexInput input) {
            if (storeMetrics == StoreMetrics.NOOP_HOLDER) {
                return input;
            }
            return StoreMetricsIndexInput.create(input.toString(), input, storeMetrics.singleThreaded());
        }

        @Override
        public IndexInput clone() {
            var bufferClone = tryCloneBuffer();
            if (bufferClone != null) {
                return bufferClone;
            }
            try {
                return executeLocallyOrReopen(current -> {
                    if (current.isCached()) {
                        // We clone the actual delegate input. No need to clone our Delegate wrapper with the "cached" flag.
                        IndexInput inputToClone = current.getDelegate();
                        assert FilterIndexInput.unwrap(inputToClone) instanceof BlobCacheIndexInput : toString();
                        return accountBytesRead(seekOnClone(inputToClone.clone()));
                    } else {
                        final var clone = (ReopeningIndexInput) super.clone();
                        clone.delegate = (Delegate) current.clone();
                        clone.clone = true;
                        return clone;
                    }
                });
            } catch (IOException e) {
                assert false : e;
                throw new UncheckedIOException(e);
            }
        }

        /**
         * Apply the super file pointer (based on buffer position) to the cloned object.
         */
        private IndexInput seekOnClone(IndexInput clone) {
            try {
                clone.seek(getFilePointer());
            } catch (IOException e) {
                assert false : e;
                throw new UncheckedIOException(e);
            }
            return clone;
        }

        @Override
        public IndexInput slice(String sliceDescription, long sliceOffset, long sliceLength) throws IOException {
            var arraySlice = trySliceBuffer(sliceDescription, sliceOffset, length());
            if (arraySlice != null) {
                return arraySlice;
            }
            assert sliceDescription != null;
            return executeLocallyOrReopen(current -> {
                if (current.isCached()) {
                    assert FilterIndexInput.unwrap(current.getDelegate()) instanceof BlobCacheIndexInput : toString();
                    return accountBytesRead(current.slice(sliceDescription, sliceOffset, sliceLength));
                } else {
                    ensureSlice(sliceDescription, sliceOffset, sliceLength, current);
                    var slice = new ReopeningIndexInput(
                        name,
                        sliceLength,
                        context,
                        null,
                        (Delegate) current.slice(sliceDescription, sliceOffset, sliceLength),
                        sliceDescription,
                        this.sliceOffset + sliceOffset,
                        sliceLength
                    );
                    slice.clone = true;
                    slice.accountBytesReadTo(storeMetrics.singleThreaded());
                    return slice;
                }
            });
        }

        @Override
        protected void readInternal(ByteBuffer b) throws IOException {
            executeLocallyOrReopen(current -> {
                assert assertPositionMatchesFilePointer(current);
                var len = b.remaining();
                var offset = b.position();
                current.readBytes(b.array(), offset, len);
                b.position(offset + len);
                position += len;
                storeMetrics.instance().addBytesRead(len);
                return null;
            });
        }

        @Override
        public boolean withMemorySegmentSlice(
            long offset,
            long length,
            IntFunction<MemorySegment> scratch,
            CheckedConsumer<MemorySegment, IOException> action
        ) throws IOException {
            if (length < getBufferSize()) {
                // A read this small is cheaper through the buffer: one refill serves several consecutive reads, whereas every
                // direct access pays for an executeLocallyOrReopen. This is the same trade-off readBytes makes with its own
                // `len < bufferSize` check. Only single reads are affected.
                return false;
            }
            return executeLocallyOrReopen(current -> {
                IndexInput inner = current.getDelegate();
                // We do not need to unwrap, as getDelegate() is the innermost input.
                // If this changes and a wrapper is introduced, either ensure it implements DAI/MSAI too, or unwrap it to get the
                // underlying DAI/MSAI, then remove this assertion
                assert FilterIndexInput.unwrap(inner) == inner : "unexpected wrapper: getDelegate() should be the innermost input";
                if (inner instanceof MemorySegmentAccessInput msai) {
                    MemorySegment slice = msai.segmentSliceOrNull(offset, length);
                    if (slice == null) {
                        // the requested range straddles an mmap chunk boundary
                        return false;
                    }
                    try {
                        action.accept(slice);
                    } finally {
                        // keep the owner of the mmap arena reachable across the action, which may be a native downcall
                        Reference.reachabilityFence(msai);
                    }
                    return true;
                }
                if (inner instanceof DirectAccessInput dai) {
                    return dai.withMemorySegmentSlice(offset, length, scratch, action);
                }
                return false;
            });
        }

        @Override
        public boolean withSliceAddresses(
            long[] offsets,
            int length,
            int count,
            MemorySegment addressesScratch,
            CheckedConsumer<MemorySegment, IOException> action
        ) throws IOException {
            if (DirectAccessInput.checkSlicesArgs(offsets, count, addressesScratch)) {
                return false;
            }
            return executeLocallyOrReopen(current -> {
                IndexInput inner = current.getDelegate();
                // We do not need to unwrap, as getDelegate() is the innermost input.
                // See also withMemorySegmentSlice.
                assert FilterIndexInput.unwrap(inner) == inner : "unexpected wrapper: getDelegate() should be the innermost input";
                if (inner instanceof MemorySegmentAccessInput msai) {
                    return IndexInputUtils.resolveFromMmap(msai, offsets, length, count, addressesScratch, action);
                }
                if (inner instanceof DirectAccessInput dai) {
                    return dai.withSliceAddresses(offsets, length, count, addressesScratch, action);
                }
                return false;
            });
        }

        private synchronized Delegate reopenInputFromCache() throws IOException {
            if (delegate.isCached() == false) {
                try {
                    if (closed == false) {
                        var next = cacheDirectory.openInput(name, context);
                        assert FilterIndexInput.unwrap(next) instanceof BlobCacheIndexInput : next;
                        if (this.sliceDescription != null) {
                            next = next.slice(this.sliceDescription, this.sliceOffset, this.sliceLength);
                        }
                        if (position > 0L) {
                            next.seek(position);
                        }
                        delegate.close();
                        Delegate nextDelegate = new CachedDelegate(name, next, clone);
                        this.delegate = nextDelegate;
                        return nextDelegate;
                    }
                } catch (IOException e) {
                    logger.error(() -> "Failed to reopen " + this, e);
                    assert false : e;
                    throw e;
                }
            }
            return delegate;
        }

        @Override
        public String toString() {
            return "ReopeningIndexInput {["
                + name
                + "], context="
                + context
                + ", delegate="
                + delegate
                + ", clone="
                + clone
                + ", position="
                + position
                + ", sliceDescription="
                + sliceDescription
                + ", sliceOffset="
                + sliceOffset
                + ", sliceLength="
                + sliceLength
                + '}';
        }

        private boolean assertPositionMatchesFilePointer(IndexInput in) {
            var filePointer = in.getFilePointer();
            assert position == filePointer
                : "Expect position [" + position + "] to be equal to file pointer [" + filePointer + "] of IndexInput " + in;
            return true;
        }
    }

    private static class BytesSizeIndexOutput extends FilterIndexOutput {

        private final IntConsumer consumer;

        BytesSizeIndexOutput(IndexOutput out, IntConsumer consumer) {
            super("BytesSizeIndexOutput(" + out.getName() + ')', out);
            this.consumer = Objects.requireNonNull(consumer);
        }

        @Override
        public void writeByte(byte b) throws IOException {
            super.writeByte(b);
            consumer.accept(1);
        }

        @Override
        public void writeBytes(byte[] b, int offset, int length) throws IOException {
            super.writeBytes(b, offset, length);
            consumer.accept(length);
        }
    }
}
