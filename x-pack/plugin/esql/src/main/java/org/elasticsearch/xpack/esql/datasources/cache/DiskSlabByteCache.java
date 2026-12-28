/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings;
import org.elasticsearch.common.cache.CacheLoader;
import org.elasticsearch.common.io.Channels;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RelativeByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.zip.CRC32C;

/**
 * Node-local SSD/disk implementation of {@link ExternalByteCache} backed by dual append-only rings
 * of fixed-size {@link FileChannel} slab files partitioned by {@link Kind}.
 *
 * <ul>
 *   <li>{@link Kind#METADATA} ring ({@code meta-slab-<id>.bin}, ~20% budget, 1–32 MiB slabs):
 *       admits on first touch and performs bounded ({@code <= 25%} of slab) second-chance
 *       relocation of verified-hit entries via exact-slot CAS ({@code index.replace(k, old, new)})
 *       so concurrent invalidation or replacement can never be resurrected.</li>
 *   <li>{@link Kind#DATA} ring ({@code data-slab-<id>.bin}, ~80% budget, 4–128 MiB slabs):
 *       caches immutable versioned range reads behind a linearized 256 KiB rotating 2-stage Bloom
 *       doorkeeper (2nd-touch admission by default) so one-shot scans allocate zero bytes and never
 *       evict metadata footers.</li>
 * </ul>
 *
 * <p>All reads are lock-free positional {@code FileChannel.read} ({@code pread}) guarded by
 * ref-counted {@link ReadLease}s and verified with {@link CRC32C}. Writes are enqueued
 * non-blockingly onto a bounded drop-on-full queue and coalesced by a single writer thread through
 * a reusable direct buffer (up to 512 KiB per ring). The writer thread's {@code finally} block is
 * the sole owner of slab retirement, channel close/unlink handoff, and direct-buffer cleanup.
 *
 * <p>On startup, stale {@code slab-*.bin}, {@code meta-slab-*.bin}, and {@code data-slab-*.bin}
 * files in the cache directory are deleted before measuring usable space or starting workers.
 */
public final class DiskSlabByteCache implements ExternalByteCache, Closeable {

    private static final Logger logger = LogManager.getLogger(DiskSlabByteCache.class);

    public static final String DIR_NAME = "esql-cache";
    public static final long DEFAULT_META_SLAB_SIZE_BYTES = 32L * 1024L * 1024L;
    public static final long DEFAULT_DATA_SLAB_SIZE_BYTES = 128L * 1024L * 1024L;
    public static final long DEFAULT_MAX_ENTRY_BYTES = 16L * 1024L * 1024L;
    public static final long DEFAULT_BLOCK_SIZE_BYTES = 2L * 1024L * 1024L;
    public static final long MIN_BLOCK_SIZE_BYTES = 1L * 1024L * 1024L;
    public static final long MAX_BLOCK_SIZE_BYTES = 4L * 1024L * 1024L;
    public static final long DEFAULT_MAX_PENDING_WRITE_BYTES = 64L * 1024L * 1024L;
    public static final long MIN_EFFECTIVE_MAX_BYTES = 32L * 1024L * 1024L;
    public static final long MIN_DISK_HEADROOM_BYTES = 1024L * 1024L * 1024L;
    public static final int COALESCE_BUFFER_BYTES = 512 * 1024;
    public static final int STREAMING_SCRATCH_BYTES = 64 * 1024;
    public static final int DEFAULT_MAX_PENDING_STREAMING_PRODUCERS = 16;
    public static final long DEFAULT_MAX_PENDING_STREAMING_HEAP_BYTES = 32L * 1024L * 1024L;

    private static final long MIN_META_BUDGET_BYTES = 2L * 1024L * 1024L;
    private static final long MIN_META_SLAB_BYTES = 1L * 1024L * 1024L;
    private static final long MIN_DATA_BUDGET_BYTES = 4L * 1024L * 1024L;
    private static final long MIN_DATA_SLAB_BYTES = 4L * 1024L * 1024L;
    private static final long MIN_MAX_ENTRIES = 4_096L;
    private static final long MAX_MAX_ENTRIES = 500_000L;
    private static final int MIN_MAX_SLAB_ENTRIES = 256;
    private static final int DEFAULT_QUEUE_CAPACITY = 4096;
    private static final int DEFAULT_READ_QUEUE_CAPACITY = 1024;
    private static final int MAX_BATCH_SIZE = 64;
    private static final long WRITER_POLL_MS = 200L;
    private static final long CLOSE_JOIN_MS = 5000L;
    private static final long DEFAULT_PRESSURE_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(5L);

    /** Logical ring class separating metadata (footers/listings) from bulk data ranges. */
    public enum Kind {
        METADATA("meta-slab-"),
        DATA("data-slab-");

        private final String filePrefix;

        Kind(String filePrefix) {
            this.filePrefix = filePrefix;
        }

        String fileName(int slabId) {
            return filePrefix + slabId + ".bin";
        }
    }

    /** Admission policy for {@link Kind#DATA} range reads. */
    public enum DataAdmission {
        SECOND_TOUCH,
        ALWAYS;

        public static DataAdmission parse(String value) {
            String normalized = Objects.requireNonNull(value, "data_admission must not be null").toLowerCase(Locale.ROOT);
            return switch (normalized) {
                case "second_touch" -> SECOND_TOUCH;
                case "always" -> ALWAYS;
                default -> throw new IllegalArgumentException(
                    "invalid esql.external.cache.disk.data_admission [" + value + "]; expected [second_touch] or [always]"
                );
            };
        }
    }

    /** Cache key for a versioned byte range in file-absolute coordinates. */
    public record RangeKey(StorageIdentity storageIdentity, String canonicalUri, String version, long fileLength, long offset, int length) {
        public RangeKey {
            Objects.requireNonNull(storageIdentity, "storageIdentity must not be null");
            Objects.requireNonNull(canonicalUri, "canonicalUri must not be null");
            Objects.requireNonNull(version, "version must not be null");
            if (fileLength <= 0) {
                throw new IllegalArgumentException("fileLength must be positive, got [" + fileLength + "]");
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be non-negative, got [" + offset + "]");
            }
            if (length <= 0) {
                throw new IllegalArgumentException("length must be positive, got [" + length + "]");
            }
        }
    }

    /** Cache key for a fixed-size, file-offset-aligned block in file-absolute coordinates. */
    public record BlockKey(StorageIdentity storageIdentity, String canonicalUri, String version, long fileLength, long blockIndex) {
        public BlockKey {
            Objects.requireNonNull(storageIdentity, "storageIdentity must not be null");
            Objects.requireNonNull(canonicalUri, "canonicalUri must not be null");
            Objects.requireNonNull(version, "version must not be null");
            if (fileLength <= 0) {
                throw new IllegalArgumentException("fileLength must be positive, got [" + fileLength + "]");
            }
            if (blockIndex < 0) {
                throw new IllegalArgumentException("blockIndex must be non-negative, got [" + blockIndex + "]");
            }
        }
    }

    /**
     * Snapshot of block-aligned read telemetry (adapter surface for per-query profile reporting;
     * reconcile {@code oversizedBypasses} with {@code bypass_oversized}).
     */
    public record BlockStats(
        long blockHits,
        long blockPartialHits,
        long blockMisses,
        long rangeFallbackHits,
        long rangeFallbackMisses,
        long alignExpandExtraBytes,
        long oversizedBypasses
    ) {}

    /** Parses and validates {@code esql.external.cache.disk.block_size} (power of two in {@code [1 MiB, 4 MiB]}). */
    public static ByteSizeValue parseBlockSize(String raw, String settingName) {
        ByteSizeValue value = ByteSizeValue.parseBytesSizeValue(raw, settingName);
        long bytes = value.getBytes();
        if (bytes < MIN_BLOCK_SIZE_BYTES || bytes > MAX_BLOCK_SIZE_BYTES || Long.bitCount(bytes) != 1) {
            throw new IllegalArgumentException("invalid " + settingName + " [" + raw + "]; must be a power of two between [1mb] and [4mb]");
        }
        return value;
    }

    private static int defaultBlockSizeForLayout(Layout layout, long maxEntryBytes) {
        if (layout.dataMaxSlabs() <= 0 || layout.dataSlabSizeBytes() <= 0L) {
            return (int) DEFAULT_BLOCK_SIZE_BYTES;
        }
        long cap = Math.min(DEFAULT_BLOCK_SIZE_BYTES, Math.min(layout.dataSlabSizeBytes(), maxEntryBytes));
        return (int) Math.max(1L, Long.highestOneBit(cap));
    }

    /**
     * Publication hook invoked around the final no-I/O {@code publishLock} commit step so callers
     * (e.g., PR4 partition-scoped caches) can enforce a {@code caller monitor -> publishLock}
     * ordering and re-verify generation/ticket state atomically before committing.
     */
    @FunctionalInterface
    public interface PublishAction {
        void publish(Runnable commit);

        /** Called once if a queued task terminates before reaching {@link #publish(Runnable)}. */
        default void onAborted() {}
    }

    /** Bounded sink passed to {@link StreamingWriter} producers. */
    public interface StreamingSink {
        void write(byte[] src, int off, int len) throws IOException;

        void write(ByteBuffer src) throws IOException;

        long writtenBytes();
    }

    /** Streaming producer writing an exact known byte length into a fixed 64 KiB scratch sink. */
    @FunctionalInterface
    public interface StreamingWriter {
        void write(StreamingSink sink) throws IOException;
    }

    /** Dual-ring budget layout guaranteeing {@code metaTotal + dataTotal <= effectiveMaxBytes}. */
    record Layout(long metaSlabSizeBytes, int metaMaxSlabs, long dataSlabSizeBytes, int dataMaxSlabs, int maxEntries, int maxSlabEntries) {
        long totalPhysicalBytes() {
            return metaSlabSizeBytes * metaMaxSlabs + dataSlabSizeBytes * dataMaxSlabs;
        }
    }

    /** Ref-counted read lease holding a slab alive while a caller performs a lock-free {@code pread}. */
    public static final class ReadLease implements AutoCloseable {
        private final Object key;
        private final SlabSlot slot;
        private final Slab slab;
        @Nullable
        private final DiskCacheStatsCounters stats;
        private final AtomicBoolean released = new AtomicBoolean();

        private ReadLease(Object key, SlabSlot slot, Slab slab, @Nullable DiskCacheStatsCounters stats) {
            this.key = key;
            this.slot = slot;
            this.slab = slab;
            this.stats = stats;
        }

        public int length() {
            return slot.length;
        }

        public Kind kind() {
            return slot.kind;
        }

        boolean hasExpiry() {
            return slot.hasExpiry;
        }

        long expiresAtNanos() {
            return slot.expiresAtNanos;
        }

        int slabRefCountForTests() {
            return slab.refCount.get();
        }

        long ticket() {
            return slot.ticket;
        }

        @Override
        public void close() {
            if (released.compareAndSet(false, true)) {
                slab.decRef();
            }
        }
    }

    /**
     * Chunked cursor over a {@link ReadLease} that owns {@link ReadLease#close()} on constructor
     * failure, EOF, verification error, and early close. Enforces overflow-safe committed-extent
     * bounds, rejects short reads, and verifies exact length plus {@link CRC32C} before callers
     * accept parsed output.
     */
    public final class VerifiedChunkReader implements AutoCloseable {
        private final ReadLease lease;
        private final CRC32C crc = new CRC32C();
        private int position;
        private boolean closedReader;
        private boolean verified;

        private VerifiedChunkReader(ReadLease lease) throws IOException {
            if (lease == null) {
                throw new IllegalArgumentException("lease must not be null");
            }
            this.lease = lease;
            boolean ok = false;
            try {
                if (isExpired(lease.slot)) {
                    removeSlotExact(lease.key, lease.slot);
                    misses.incrementAndGet();
                    recordMiss(lease.stats, lease.slot.kind);
                    throw new IOException("disk cache entry expired for key [" + lease.key + "]");
                }
                long committed = lease.slab.committedBytes;
                if (lease.slot.offset < 0
                    || lease.slot.length <= 0
                    || committed < lease.slot.length
                    || lease.slot.offset > committed - lease.slot.length) {
                    handleCorruptOrIoError(
                        lease,
                        "slot bounds [" + lease.slot.offset + "+" + lease.slot.length + "] exceed committed [" + committed + "]"
                    );
                    throw new IOException("disk cache slot exceeds committed extent for key [" + lease.key + "]");
                }
                ok = true;
            } finally {
                if (ok == false) {
                    close();
                }
            }
        }

        public int totalLength() {
            return lease.slot.length;
        }

        public int read(ByteBuffer dst) throws IOException {
            if (closedReader) {
                throw new IOException("chunk reader is closed");
            }
            int remaining = lease.slot.length - position;
            if (remaining <= 0) {
                lease.close();
                return -1;
            }
            if (dst.remaining() == 0) {
                return 0;
            }
            int toRead = Math.min(dst.remaining(), remaining);
            int startPos = dst.position();
            int savedLimit = dst.limit();
            dst.limit(startPos + toRead);
            try {
                int read = Channels.readFromFileChannel(lease.slab.channel, lease.slot.offset + position, dst);
                if (read <= 0) {
                    handleCorruptOrIoError(lease, "short chunk read at offset [" + (lease.slot.offset + position) + "]: got " + read);
                    close();
                    throw new IOException("short read from disk cache slab for key [" + lease.key + "]");
                }
                ByteBuffer slice = dst.duplicate();
                slice.position(startPos).limit(startPos + read);
                crc.update(slice);
                position += read;
                if (position == lease.slot.length) {
                    lease.close();
                }
                return read;
            } catch (IOException e) {
                if (closedReader == false) {
                    handleCorruptOrIoError(lease, e.getMessage());
                    close();
                }
                throw e;
            } finally {
                dst.limit(savedLimit);
            }
        }

        /**
         * Verifies that exactly {@link #totalLength()} bytes were consumed and that the computed
         * {@link CRC32C} matches the stored slot checksum. Always closes the underlying lease.
         */
        public boolean verifyExactEofAndCrc() {
            if (verified) {
                return true;
            }
            if (closedReader) {
                return false;
            }
            try {
                if (position != lease.slot.length) {
                    handleCorruptOrIoError(lease, "chunk reader not at EOF: position " + position + " != length " + lease.slot.length);
                    return false;
                }
                int actualCrc = (int) crc.getValue();
                if (actualCrc != lease.slot.crc32c) {
                    handleCorruptOrIoError(
                        lease,
                        "CRC32C mismatch for chunk slot ["
                            + lease.slot.slabId
                            + "@"
                            + lease.slot.offset
                            + "]: expected "
                            + lease.slot.crc32c
                            + ", actual "
                            + actualCrc
                    );
                    return false;
                }
                lease.slot.hit = true;
                hits.incrementAndGet();
                recordHit(lease.stats, lease.slot.kind, lease.slot.length);
                verified = true;
                return true;
            } finally {
                close();
            }
        }

        @Override
        public void close() {
            if (closedReader == false) {
                closedReader = true;
                lease.close();
            }
        }
    }

    /** Disk-read task that can be explicitly aborted when drained by {@link #close()}. */
    interface ReadTask extends Runnable {
        void abort();
    }

    /** Hook for deleting a closed slab file (overridable in unit tests to simulate unlink failures). */
    @FunctionalInterface
    interface SlabDeleter {
        boolean deleteIfExists(Path path) throws IOException;
    }

    /** Hook for opening slab channels (overridable in unit tests to inject short/failing/slow writes). */
    @FunctionalInterface
    interface SlabChannelFactory {
        FileChannel open(Path path) throws IOException;
    }

    /** Runtime disk-space and effective node-watermark headroom probe gating new slab creation. */
    @FunctionalInterface
    interface DiskSpaceProbe {
        long usableBytes() throws IOException;

        default long totalBytes() throws IOException {
            return 0L;
        }

        default long requiredHeadroomBytes(long totalBytes) {
            return Math.max(MIN_DISK_HEADROOM_BYTES, totalBytes / 10L);
        }
    }

    /**
     * Slot metadata stored in {@link #index}. Deliberately a final class (not a record) so
     * {@code index.replace(k, oldSlot, newSlot)} and {@code index.remove(k, slot)} match exact
     * slot object identity while {@link #hit} tracks verified reads lock-free.
     */
    private static final class SlabSlot {
        private final int slabId;
        private final long offset;
        private final int length;
        private final int crc32c;
        private final boolean hasExpiry;
        private final long expiresAtNanos;
        private final long ticket;
        private final Kind kind;
        private volatile boolean hit;

        private SlabSlot(int slabId, long offset, int length, int crc32c, boolean hasExpiry, long expiresAtNanos, Kind kind) {
            this(slabId, offset, length, crc32c, hasExpiry, expiresAtNanos, 0L, kind);
        }

        private SlabSlot(int slabId, long offset, int length, int crc32c, boolean hasExpiry, long expiresAtNanos, long ticket, Kind kind) {
            this.slabId = slabId;
            this.offset = offset;
            this.length = length;
            this.crc32c = crc32c;
            this.hasExpiry = hasExpiry;
            this.expiresAtNanos = expiresAtNanos;
            this.ticket = ticket;
            this.kind = kind;
        }
    }

    private record SlabEntry(Object key, SlabSlot slot) {}

    private static final class PendingWrite {
        private final Object key;
        private volatile boolean cancelled;

        private PendingWrite(Object key) {
            this.key = key;
        }
    }

    private static final class WriteTask {
        private final Object key;
        private final Kind kind;
        @Nullable
        private byte[] bytes;
        private final int encodedLength;
        private final boolean hasExpiry;
        private final long expiresAtNanos;
        private final long ticket;
        private final PendingWrite pendingWrite;
        private final long epoch;
        @Nullable
        private PublishAction publishAction;
        @Nullable
        private Runnable onCommittedInsert;
        @Nullable
        private StreamingWriter streamingProducer;
        @Nullable
        private DiskCacheStatsCounters stats;
        private final boolean streaming;
        private final long estimatedProducerHeapBytes;
        private boolean publishInvoked;
        private boolean released;

        private WriteTask(
            Object key,
            Kind kind,
            @Nullable byte[] bytes,
            int encodedLength,
            boolean hasExpiry,
            long expiresAtNanos,
            long ticket,
            PendingWrite pendingWrite,
            long epoch,
            @Nullable PublishAction publishAction,
            @Nullable Runnable onCommittedInsert,
            @Nullable StreamingWriter streamingProducer,
            long estimatedProducerHeapBytes,
            @Nullable DiskCacheStatsCounters stats
        ) {
            this.key = key;
            this.kind = kind;
            this.bytes = bytes;
            this.encodedLength = encodedLength;
            this.hasExpiry = hasExpiry;
            this.expiresAtNanos = expiresAtNanos;
            this.ticket = ticket;
            this.pendingWrite = pendingWrite;
            this.epoch = epoch;
            this.publishAction = publishAction;
            this.onCommittedInsert = onCommittedInsert;
            this.streamingProducer = streamingProducer;
            this.stats = stats;
            this.streaming = streamingProducer != null;
            this.estimatedProducerHeapBytes = estimatedProducerHeapBytes;
        }

        private boolean isStreaming() {
            return streaming;
        }
    }

    private static final class Slab {
        private final int id;
        private final Kind kind;
        private final Path path;
        private final FileChannel channel;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private final AtomicInteger physicalSlabCount;
        private final SlabDeleter slabDeleter;
        // Writer-thread-only reverse history list bounded by maxSlabEntries.
        private final List<SlabEntry> entries = new ArrayList<>();
        // Writer-thread-only write cursor; committedBytes published volatile after writeFully returns.
        private long writePos = 0L;
        private volatile long committedBytes = 0L;
        private boolean dirtyAfterFailure = false;

        private Slab(int id, Kind kind, Path path, FileChannel channel, AtomicInteger physicalSlabCount, SlabDeleter slabDeleter) {
            this.id = id;
            this.kind = kind;
            this.path = path;
            this.channel = channel;
            this.physicalSlabCount = physicalSlabCount;
            this.slabDeleter = slabDeleter;
        }

        private boolean isSoleOwner() {
            return refCount.get() == 1;
        }

        private boolean tryIncRef() {
            while (true) {
                int current = refCount.get();
                if (current <= 0) {
                    return false;
                }
                if (refCount.compareAndSet(current, current + 1)) {
                    return true;
                }
            }
        }

        private void decRef() {
            if (refCount.decrementAndGet() == 0) {
                closeAndDelete();
            }
        }

        private void closeAndDelete() {
            try {
                channel.close();
            } catch (IOException e) {
                logger.debug("failed to close slab [{}]", path, e);
            }
            try {
                slabDeleter.deleteIfExists(path);
                // Only release the physical slab reservation once unlink completes without error.
                physicalSlabCount.decrementAndGet();
            } catch (IOException e) {
                logger.warn(() -> "failed to delete disk cache slab [" + path + "]; retaining physical slab reservation", e);
            }
        }
    }

    /**
     * Per-kind append-only slab ring owned exclusively by the single writer thread.
     * Readers access published slabs lock-free via {@link #slabs}.
     */
    private static final class SlabRing {
        private final Kind kind;
        private final long slabSizeBytes;
        private final int maxSlabs;
        private final long maxEntryBytes;
        private final int maxSlabEntries;
        private final long relocationReserveBytes;
        private final Deque<Slab> slabOrder = new ArrayDeque<>();
        private final AtomicInteger physicalSlabCount = new AtomicInteger();
        @Nullable
        private Slab activeSlab;
        // Writer-thread-only reusable buffers (cleared in writer finally).
        @Nullable
        private ByteBuffer coalesceBuffer;
        @Nullable
        private ByteBuffer streamingScratchBuffer;

        private SlabRing(Kind kind, long slabSizeBytes, int maxSlabs, long maxEntryBytes, int maxSlabEntries, boolean enableRelocation) {
            this.kind = kind;
            this.slabSizeBytes = slabSizeBytes;
            this.maxSlabs = maxSlabs;
            this.maxEntryBytes = Math.min(maxEntryBytes, slabSizeBytes);
            this.maxSlabEntries = maxSlabEntries;
            this.relocationReserveBytes = enableRelocation && maxSlabs >= 2 ? slabSizeBytes / 4L : 0L;
            this.coalesceBuffer = ByteBuffer.allocateDirect((int) Math.min(COALESCE_BUFFER_BYTES, slabSizeBytes));
            if (kind == Kind.METADATA) {
                this.streamingScratchBuffer = ByteBuffer.allocateDirect((int) Math.min(STREAMING_SCRATCH_BYTES, slabSizeBytes));
            }
        }

        private void releaseWriterBuffers() {
            coalesceBuffer = null;
            streamingScratchBuffer = null;
        }
    }

    /**
     * Linearized 2-stage rotating Bloom doorkeeper sized at {@code 2 x 1,048,576 bits = 256 KiB}
     * with {@code k = 4} probes rotating every {@code 100,000} distinct insertions (~2.01% combined
     * FP rate). Pure bit operations under one monitor before any payload copy or queue offer.
     */
    static final class RotatingBloomDoorkeeper {
        static final int WORDS_PER_FILTER = 16_384; // 16,384 * 64 = 1,048,576 bits = 128 KiB
        static final int BIT_MASK = (WORDS_PER_FILTER * Long.SIZE) - 1;
        static final int ROTATE_THRESHOLD = 100_000;

        private static final long RANGE_KEY_DOMAIN = 0x52414E47454B4559L;
        private static final long BLOCK_KEY_DOMAIN = 0x424C4F434B4B4559L;

        private long[] active = new long[WORDS_PER_FILTER];
        private long[] previous = new long[WORDS_PER_FILTER];
        private int activeCount;
        private int rotationCount;

        synchronized boolean shouldAdmit(RangeKey key) {
            long h1 = hashKey(key, 0x9E3779B97F4A7C15L ^ RANGE_KEY_DOMAIN);
            long h2 = hashKey(key, 0xBF58476D1CE4E5B9L ^ RANGE_KEY_DOMAIN);
            return checkAndAdd(h1, h2);
        }

        synchronized boolean shouldAdmit(BlockKey key) {
            long h1 = hashBlockKey(key, 0x9E3779B97F4A7C15L ^ BLOCK_KEY_DOMAIN);
            long h2 = hashBlockKey(key, 0xBF58476D1CE4E5B9L ^ BLOCK_KEY_DOMAIN);
            return checkAndAdd(h1, h2);
        }

        private boolean checkAndAdd(long h1, long h2) {
            int p0 = (int) (h1 & BIT_MASK);
            int p1 = (int) ((h1 >>> 20) & BIT_MASK);
            int p2 = (int) (h2 & BIT_MASK);
            int p3 = (int) ((h2 >>> 20) & BIT_MASK);

            if (contains(active, p0, p1, p2, p3) || contains(previous, p0, p1, p2, p3)) {
                return true;
            }
            add(active, p0, p1, p2, p3);
            if (++activeCount >= ROTATE_THRESHOLD) {
                long[] recycled = previous;
                Arrays.fill(recycled, 0L);
                previous = active;
                active = recycled;
                activeCount = 0;
                rotationCount++;
            }
            return false;
        }

        synchronized void clear() {
            Arrays.fill(active, 0L);
            Arrays.fill(previous, 0L);
            activeCount = 0;
        }

        synchronized int rotationCountForTests() {
            return rotationCount;
        }

        synchronized int activeCountForTests() {
            return activeCount;
        }

        private static boolean contains(long[] bits, int p0, int p1, int p2, int p3) {
            return isSet(bits, p0) && isSet(bits, p1) && isSet(bits, p2) && isSet(bits, p3);
        }

        private static boolean isSet(long[] bits, int bit) {
            return (bits[bit >>> 6] & (1L << bit)) != 0L;
        }

        private static void add(long[] bits, int p0, int p1, int p2, int p3) {
            bits[p0 >>> 6] |= (1L << p0);
            bits[p1 >>> 6] |= (1L << p1);
            bits[p2 >>> 6] |= (1L << p2);
            bits[p3 >>> 6] |= (1L << p3);
        }

        private static long hashKey(RangeKey key, long seed) {
            long h = mix64(seed ^ key.storageIdentity().hashCode());
            h = hashString(h, key.canonicalUri());
            h = mix64(h ^ 0xD6E8FEB86659FD93L);
            h = hashString(h, key.version());
            h = mix64(h ^ key.fileLength());
            h = mix64(h ^ key.offset());
            h = mix64(h ^ key.length());
            return h;
        }

        private static long hashBlockKey(BlockKey key, long seed) {
            long h = mix64(seed ^ key.storageIdentity().hashCode());
            h = hashString(h, key.canonicalUri());
            h = mix64(h ^ 0xD6E8FEB86659FD93L);
            h = hashString(h, key.version());
            h = mix64(h ^ key.fileLength());
            h = mix64(h ^ key.blockIndex());
            return h;
        }

        private static long hashString(long h, String s) {
            int len = s.length();
            h = mix64(h ^ len);
            for (int i = 0; i < len; i++) {
                h = mix64(h * 31L + s.charAt(i));
            }
            return h;
        }

        private static long mix64(long z) {
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            return z ^ (z >>> 31);
        }
    }

    /** Bounded sink rejecting overrun before any extra byte reaches the slab {@link FileChannel}. */
    private static final class CountingBoundedSink implements StreamingSink {
        private final FileChannel channel;
        private final long baseOffset;
        private final int exactLength;
        private final ByteBuffer scratch;
        private final CRC32C crc = new CRC32C();
        private long written;
        private long flushed;
        private boolean anyChannelWrite;

        private CountingBoundedSink(FileChannel channel, long baseOffset, int exactLength, ByteBuffer scratch) {
            this.channel = channel;
            this.baseOffset = baseOffset;
            this.exactLength = exactLength;
            this.scratch = scratch;
            this.scratch.clear();
        }

        @Override
        public void write(byte[] src, int off, int len) throws IOException {
            Objects.requireNonNull(src, "src must not be null");
            if (off < 0 || len < 0 || len > src.length - off) {
                throw new IndexOutOfBoundsException("invalid slice off=" + off + " len=" + len + " src.length=" + src.length);
            }
            if (len == 0) {
                return;
            }
            // Reject overrun before copying or writing any byte to the FileChannel.
            if (len > exactLength - written) {
                throw new IOException(
                    "streaming producer overrun: attempted " + len + " bytes at " + written + " with exactLength " + exactLength
                );
            }
            int remaining = len;
            int cursor = off;
            while (remaining > 0) {
                int chunk = Math.min(remaining, scratch.remaining());
                scratch.put(src, cursor, chunk);
                crc.update(src, cursor, chunk);
                cursor += chunk;
                remaining -= chunk;
                written += chunk;
                if (scratch.hasRemaining() == false) {
                    flushScratch();
                }
            }
        }

        @Override
        public void write(ByteBuffer src) throws IOException {
            Objects.requireNonNull(src, "src must not be null");
            int len = src.remaining();
            if (len == 0) {
                return;
            }
            // Reject overrun before copying or writing any byte to the FileChannel.
            if (len > exactLength - written) {
                throw new IOException(
                    "streaming producer overrun: attempted " + len + " bytes at " + written + " with exactLength " + exactLength
                );
            }
            int origLimit = src.limit();
            while (src.hasRemaining()) {
                int chunk = Math.min(src.remaining(), scratch.remaining());
                int end = src.position() + chunk;
                src.limit(end);
                ByteBuffer crcSlice = src.duplicate();
                crc.update(crcSlice);
                scratch.put(src);
                src.limit(origLimit);
                written += chunk;
                if (scratch.hasRemaining() == false) {
                    flushScratch();
                }
            }
        }

        @Override
        public long writtenBytes() {
            return written;
        }

        private int finishAndVerifyCrc() throws IOException {
            if (written != exactLength) {
                throw new IOException("streaming producer underrun: wrote " + written + " bytes != exactLength " + exactLength);
            }
            flushScratch();
            return (int) crc.getValue();
        }

        private void flushScratch() throws IOException {
            if (scratch.position() == 0) {
                return;
            }
            scratch.flip();
            anyChannelWrite = true;
            writeFully(channel, scratch, baseOffset + flushed);
            flushed += scratch.limit();
            scratch.clear();
        }
    }

    private final Path cacheDir;
    private final SlabRing metaRing;
    @Nullable
    private final SlabRing dataRing;
    private final DataAdmission dataAdmission;
    @Nullable
    private final RotatingBloomDoorkeeper doorkeeper;
    private final int maxEntries;
    private final long maxPendingWriteBytes;
    private final int blockSizeBytes;
    private final int queueCapacity;
    private final int maxPendingStreamingProducers;
    private final long maxPendingStreamingHeapBytes;
    private final long pressureWindowNanos;
    private final LongSupplier nanoClock;
    private final SlabChannelFactory channelFactory;
    @Nullable
    private final DiskSpaceProbe diskSpaceProbe;
    private volatile SlabDeleter slabDeleter;

    private final ConcurrentHashMap<Object, SlabSlot> index = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Slab> slabs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<FooterByteCache.Key, CompletableFuture<byte[]>> inFlightFooters = new ConcurrentHashMap<>();
    private final ArrayBlockingQueue<WriteTask> writeQueue;
    private final AtomicInteger nextSlabId = new AtomicInteger();

    // Short no-I/O monitor serializing activeWrites registration, index mutations, liveIndexedBytes, and cancellation.
    // Lock order when combined with caller PublishAction: caller monitor -> publishLock -> writeQueue lock.
    private final Object publishLock = new Object();
    private final Map<Object, List<PendingWrite>> activeWrites = new HashMap<>();
    private final AtomicLong liveIndexedBytes = new AtomicLong();
    private final AtomicLong requestedRetireEpoch = new AtomicLong();
    private volatile long completedRetireEpoch;

    // Atomic streaming producer budget (count + estimated heap bytes updated together under streamingBudgetLock).
    private final Object streamingBudgetLock = new Object();
    private int pendingStreamingProducers;
    private long pendingStreamingHeapBytes;

    private final AtomicLong pendingWriteBytes = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean hasPressureEvent = new AtomicBoolean();
    private final AtomicLong lastPressureEventNanos = new AtomicLong();

    // Telemetry counters.
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong misses = new AtomicLong();
    private final AtomicLong writes = new AtomicLong();
    private final AtomicLong drops = new AtomicLong();
    private final AtomicLong doorkeeperRejects = new AtomicLong();
    private final AtomicLong evictions = new AtomicLong();
    private final AtomicLong relocations = new AtomicLong();
    private final AtomicLong corruptOrIoErrors = new AtomicLong();
    private final AtomicLong blockHits = new AtomicLong();
    private final AtomicLong blockPartialHits = new AtomicLong();
    private final AtomicLong blockMisses = new AtomicLong();
    private final AtomicLong rangeFallbackHits = new AtomicLong();
    private final AtomicLong rangeFallbackMisses = new AtomicLong();
    private final AtomicLong alignExpandExtraBytes = new AtomicLong();
    private final AtomicLong oversizedBypasses = new AtomicLong();
    private volatile ExternalSourceMetrics metrics = ExternalSourceMetrics.NOOP;
    @Nullable
    private volatile Consumer<FooterByteCache.Key> beforeFooterRecheckForTests;

    /**
     * Attaches the node-level {@link ExternalSourceMetrics} sink so all disk-cache hits, misses,
     * bytes, bypasses, doorkeeper rejects, writes, drops, and evictions are published to APM
     * meters (including unattributed reads without an active {@link ExternalPlanningIo}).
     */
    public void attachMetrics(@Nullable ExternalSourceMetrics metrics) {
        this.metrics = metrics == null ? ExternalSourceMetrics.NOOP : metrics;
    }

    private final Thread writerThread;
    private final ExecutorService readExecutor;
    private final int readThreads;
    private final Set<ReadTask> pendingReads = ConcurrentHashMap.newKeySet();

    /**
     * Opens a production {@link DiskSlabByteCache} using the server-entitled {@link FileStore}
     * from {@code NodeEnvironment.dataPaths()[0].fileStore}. Creates the directory and wipes all
     * stale owned slab files before querying usable space. Returns {@code null} (logging one WARN)
     * if effective usable budget falls below {@link #MIN_EFFECTIVE_MAX_BYTES}.
     */
    @Nullable
    public static DiskSlabByteCache openFromDataPath(
        Path cacheDir,
        @Nullable FileStore fileStore,
        long configuredMaxBytes,
        boolean rangeReadsEnabled,
        DataAdmission dataAdmission
    ) throws IOException {
        return openFromDataPath(cacheDir, fileStore, configuredMaxBytes, rangeReadsEnabled, dataAdmission, Settings.EMPTY, null);
    }

    @Nullable
    public static DiskSlabByteCache openFromDataPath(
        Path cacheDir,
        @Nullable FileStore fileStore,
        long configuredMaxBytes,
        boolean rangeReadsEnabled,
        DataAdmission dataAdmission,
        Settings settings,
        @Nullable ClusterSettings clusterSettings
    ) throws IOException {
        return openFromDataPath(
            cacheDir,
            fileStore,
            configuredMaxBytes,
            rangeReadsEnabled,
            dataAdmission,
            (int) DEFAULT_BLOCK_SIZE_BYTES,
            settings,
            clusterSettings
        );
    }

    @Nullable
    public static DiskSlabByteCache openFromDataPath(
        Path cacheDir,
        @Nullable FileStore fileStore,
        long configuredMaxBytes,
        boolean rangeReadsEnabled,
        DataAdmission dataAdmission,
        int blockSizeBytes,
        Settings settings,
        @Nullable ClusterSettings clusterSettings
    ) throws IOException {
        Objects.requireNonNull(cacheDir, "cacheDir must not be null");
        if (blockSizeBytes < MIN_BLOCK_SIZE_BYTES || blockSizeBytes > MAX_BLOCK_SIZE_BYTES || Integer.bitCount(blockSizeBytes) != 1) {
            throw new IllegalArgumentException(
                "blockSizeBytes must be a power of two between [1mb] and [4mb], got [" + blockSizeBytes + "]"
            );
        }
        if (configuredMaxBytes <= 0) {
            return null;
        }
        Files.createDirectories(cacheDir);
        wipeExistingSlabs(cacheDir, Files::deleteIfExists);
        DiskSpaceProbe probe = fileStore == null ? null : fileStoreProbe(fileStore, settings, clusterSettings);
        long effectiveMaxBytes = configuredMaxBytes;
        if (probe != null) {
            long totalSpace = probe.totalBytes();
            long usableSpace = probe.usableBytes();
            long headroom = probe.requiredHeadroomBytes(totalSpace);
            effectiveMaxBytes = computeEffectiveMaxBytes(configuredMaxBytes, totalSpace, usableSpace, headroom);
        }
        if (effectiveMaxBytes < MIN_EFFECTIVE_MAX_BYTES) {
            logger.warn(
                "disabling ES|QL disk byte cache at [{}]: effective usable budget [{}] is below minimum [{}]",
                cacheDir,
                effectiveMaxBytes,
                MIN_EFFECTIVE_MAX_BYTES
            );
            return null;
        }
        Layout layout = computeLayout(positive(effectiveMaxBytes, "effectiveMaxBytes"), rangeReadsEnabled);
        if (layout.dataMaxSlabs() > 0 && blockSizeBytes > layout.dataSlabSizeBytes()) {
            throw new IllegalArgumentException(
                "esql.external.cache.disk.block_size [" + blockSizeBytes + "] exceeds data slab size [" + layout.dataSlabSizeBytes() + "]"
            );
        }
        return new DiskSlabByteCache(
            cacheDir,
            layout,
            DEFAULT_MAX_ENTRY_BYTES,
            DEFAULT_MAX_PENDING_WRITE_BYTES,
            DEFAULT_QUEUE_CAPACITY,
            dataAdmission,
            DEFAULT_MAX_PENDING_STREAMING_PRODUCERS,
            DEFAULT_MAX_PENDING_STREAMING_HEAP_BYTES,
            DEFAULT_PRESSURE_WINDOW_NANOS,
            System::nanoTime,
            Files::deleteIfExists,
            DiskSlabByteCache::openDefaultChannel,
            probe,
            blockSizeBytes
        );
    }

    static DiskSpaceProbe fileStoreProbe(FileStore fileStore, Settings settings, @Nullable ClusterSettings clusterSettings) {
        Settings effectiveSettings = settings != null ? settings : Settings.EMPTY;
        return new DiskSpaceProbe() {
            @Override
            public long usableBytes() throws IOException {
                return fileStore.getUsableSpace();
            }

            @Override
            public long totalBytes() throws IOException {
                return fileStore.getTotalSpace();
            }

            @Override
            public long requiredHeadroomBytes(long totalBytes) {
                long floor = Math.max(MIN_DISK_HEADROOM_BYTES, totalBytes / 10L);
                if (totalBytes <= 0L) {
                    return floor;
                }
                boolean enabled = clusterSettings != null
                    ? clusterSettings.get(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING)
                    : DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.get(effectiveSettings);
                if (enabled == false) {
                    return floor;
                }
                ByteSizeValue total = ByteSizeValue.ofBytes(totalBytes);
                long watermarkFreeBytes;
                if (clusterSettings != null) {
                    watermarkFreeBytes = DiskThresholdSettings.getFreeBytesThresholdLowStage(total, clusterSettings).getBytes();
                } else {
                    RelativeByteSizeValue low = DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.get(
                        effectiveSettings
                    );
                    ByteSizeValue maxHeadroom = DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_MAX_HEADROOM_SETTING.get(
                        effectiveSettings
                    );
                    watermarkFreeBytes = low.isAbsolute()
                        ? low.getAbsolute().getBytes()
                        : ByteSizeValue.subtract(total, low.calculateValue(total, maxHeadroom)).getBytes();
                }
                return Math.max(floor, watermarkFreeBytes);
            }
        };
    }

    static long computeEffectiveMaxBytes(long configuredMaxBytes, long totalSpace, long usableSpace) {
        long headroom = Math.max(MIN_DISK_HEADROOM_BYTES, totalSpace / 10L);
        return computeEffectiveMaxBytes(configuredMaxBytes, totalSpace, usableSpace, headroom);
    }

    static long computeEffectiveMaxBytes(long configuredMaxBytes, long totalSpace, long usableSpace, long headroomBytes) {
        if (configuredMaxBytes <= 0L) {
            return 0L;
        }
        long headroom = Math.max(0L, headroomBytes);
        long available = usableSpace > headroom ? usableSpace - headroom : 0L;
        return Math.min(configuredMaxBytes, available);
    }

    static Layout computeLayout(long effectiveMaxBytes, boolean rangeReadsEnabled) {
        long minMeta = Math.min(effectiveMaxBytes, MIN_META_BUDGET_BYTES);
        long metaBudget = rangeReadsEnabled ? Math.max(minMeta, effectiveMaxBytes / 5L) : effectiveMaxBytes;
        long metaSlabSize = Math.clamp(metaBudget / 2L, Math.min(MIN_META_SLAB_BYTES, metaBudget), DEFAULT_META_SLAB_SIZE_BYTES);
        int metaMaxSlabs = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, metaBudget / metaSlabSize));
        long metaTotal = metaSlabSize * metaMaxSlabs;
        long dataBudget = effectiveMaxBytes - metaTotal;

        long dataSlabSize = 0L;
        int dataMaxSlabs = 0;
        if (rangeReadsEnabled && dataBudget >= MIN_DATA_BUDGET_BYTES) {
            dataSlabSize = Math.clamp(dataBudget / 2L, MIN_DATA_SLAB_BYTES, DEFAULT_DATA_SLAB_SIZE_BYTES);
            dataMaxSlabs = (int) Math.min(Integer.MAX_VALUE, dataBudget / dataSlabSize);
            if (dataMaxSlabs <= 0) {
                dataSlabSize = 0L;
            }
        }
        int maxEntries = (int) Math.clamp(effectiveMaxBytes / 4096L, MIN_MAX_ENTRIES, MAX_MAX_ENTRIES);
        int totalMaxSlabs = Math.max(1, metaMaxSlabs + dataMaxSlabs);
        int maxSlabEntries = Math.max(MIN_MAX_SLAB_ENTRIES, maxEntries / totalMaxSlabs);
        return new Layout(metaSlabSize, metaMaxSlabs, dataSlabSize, dataMaxSlabs, maxEntries, maxSlabEntries);
    }

    public DiskSlabByteCache(Path cacheDir, long maxSizeBytes) throws IOException {
        this(cacheDir, maxSizeBytes, true, DataAdmission.SECOND_TOUCH);
    }

    public DiskSlabByteCache(Path cacheDir, long maxSizeBytes, boolean rangeReadsEnabled, DataAdmission dataAdmission) throws IOException {
        this(
            cacheDir,
            computeLayout(positive(maxSizeBytes, "maxSizeBytes"), rangeReadsEnabled),
            DEFAULT_MAX_ENTRY_BYTES,
            DEFAULT_MAX_PENDING_WRITE_BYTES,
            DEFAULT_QUEUE_CAPACITY,
            dataAdmission,
            DEFAULT_MAX_PENDING_STREAMING_PRODUCERS,
            DEFAULT_MAX_PENDING_STREAMING_HEAP_BYTES,
            DEFAULT_PRESSURE_WINDOW_NANOS,
            System::nanoTime,
            Files::deleteIfExists,
            DiskSlabByteCache::openDefaultChannel
        );
    }

    DiskSlabByteCache(
        Path cacheDir,
        Layout layout,
        long maxEntryBytes,
        long maxPendingWriteBytes,
        int queueCapacity,
        DataAdmission dataAdmission,
        int maxPendingStreamingProducers,
        long maxPendingStreamingHeapBytes,
        long pressureWindowNanos,
        LongSupplier nanoClock,
        SlabDeleter slabDeleter,
        SlabChannelFactory channelFactory
    ) throws IOException {
        this(
            cacheDir,
            layout,
            maxEntryBytes,
            maxPendingWriteBytes,
            queueCapacity,
            dataAdmission,
            maxPendingStreamingProducers,
            maxPendingStreamingHeapBytes,
            pressureWindowNanos,
            nanoClock,
            slabDeleter,
            channelFactory,
            null
        );
    }

    DiskSlabByteCache(
        Path cacheDir,
        Layout layout,
        long maxEntryBytes,
        long maxPendingWriteBytes,
        int queueCapacity,
        DataAdmission dataAdmission,
        int maxPendingStreamingProducers,
        long maxPendingStreamingHeapBytes,
        long pressureWindowNanos,
        LongSupplier nanoClock,
        SlabDeleter slabDeleter,
        SlabChannelFactory channelFactory,
        @Nullable DiskSpaceProbe diskSpaceProbe
    ) throws IOException {
        this(
            cacheDir,
            layout,
            maxEntryBytes,
            maxPendingWriteBytes,
            queueCapacity,
            dataAdmission,
            maxPendingStreamingProducers,
            maxPendingStreamingHeapBytes,
            pressureWindowNanos,
            nanoClock,
            slabDeleter,
            channelFactory,
            diskSpaceProbe,
            defaultBlockSizeForLayout(layout, maxEntryBytes)
        );
    }

    DiskSlabByteCache(
        Path cacheDir,
        Layout layout,
        long maxEntryBytes,
        long maxPendingWriteBytes,
        int queueCapacity,
        DataAdmission dataAdmission,
        int maxPendingStreamingProducers,
        long maxPendingStreamingHeapBytes,
        long pressureWindowNanos,
        LongSupplier nanoClock,
        SlabDeleter slabDeleter,
        SlabChannelFactory channelFactory,
        @Nullable DiskSpaceProbe diskSpaceProbe,
        int blockSizeBytes
    ) throws IOException {
        this.cacheDir = Objects.requireNonNull(cacheDir, "cacheDir must not be null");
        Objects.requireNonNull(layout, "layout must not be null");
        this.dataAdmission = Objects.requireNonNull(dataAdmission, "dataAdmission must not be null");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock must not be null");
        this.slabDeleter = Objects.requireNonNull(slabDeleter, "slabDeleter must not be null");
        this.channelFactory = Objects.requireNonNull(channelFactory, "channelFactory must not be null");
        this.diskSpaceProbe = diskSpaceProbe;
        positive(maxEntryBytes, "maxEntryBytes");
        positive(maxPendingWriteBytes, "maxPendingWriteBytes");
        if (blockSizeBytes <= 0 || Integer.bitCount(blockSizeBytes) != 1) {
            throw new IllegalArgumentException("blockSizeBytes must be a positive power of two, got [" + blockSizeBytes + "]");
        }
        if (layout.dataMaxSlabs() > 0
            && layout.dataSlabSizeBytes() > 0L
            && blockSizeBytes > Math.min(maxEntryBytes, layout.dataSlabSizeBytes())) {
            throw new IllegalArgumentException(
                "blockSizeBytes ["
                    + blockSizeBytes
                    + "] must not exceed data ring max entry ["
                    + Math.min(maxEntryBytes, layout.dataSlabSizeBytes())
                    + "]"
            );
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive, got [" + queueCapacity + "]");
        }
        if (maxPendingStreamingProducers <= 0) {
            throw new IllegalArgumentException("maxPendingStreamingProducers must be positive, got [" + maxPendingStreamingProducers + "]");
        }
        positive(maxPendingStreamingHeapBytes, "maxPendingStreamingHeapBytes");
        if (pressureWindowNanos < 0) {
            throw new IllegalArgumentException("pressureWindowNanos must be non-negative, got [" + pressureWindowNanos + "]");
        }
        this.maxEntries = layout.maxEntries();
        this.maxPendingWriteBytes = maxPendingWriteBytes;
        this.blockSizeBytes = blockSizeBytes;
        this.queueCapacity = queueCapacity;
        this.maxPendingStreamingProducers = maxPendingStreamingProducers;
        this.maxPendingStreamingHeapBytes = maxPendingStreamingHeapBytes;
        this.pressureWindowNanos = pressureWindowNanos;
        this.writeQueue = new ArrayBlockingQueue<>(queueCapacity);

        this.metaRing = new SlabRing(
            Kind.METADATA,
            layout.metaSlabSizeBytes(),
            layout.metaMaxSlabs(),
            maxEntryBytes,
            layout.maxSlabEntries(),
            true
        );
        if (layout.dataMaxSlabs() > 0 && layout.dataSlabSizeBytes() > 0L) {
            this.dataRing = new SlabRing(
                Kind.DATA,
                layout.dataSlabSizeBytes(),
                layout.dataMaxSlabs(),
                maxEntryBytes,
                layout.maxSlabEntries(),
                false
            );
            this.doorkeeper = dataAdmission == DataAdmission.SECOND_TOUCH ? new RotatingBloomDoorkeeper() : null;
        } else {
            this.dataRing = null;
            this.doorkeeper = null;
        }

        Files.createDirectories(this.cacheDir);
        wipeExistingSlabs(this.cacheDir, this.slabDeleter);

        this.readThreads = Math.max(2, Math.min(16, Runtime.getRuntime().availableProcessors()));
        AtomicInteger readThreadId = new AtomicInteger();
        this.readExecutor = EsExecutors.newFixed("esql-disk-cache-reader", this.readThreads, DEFAULT_READ_QUEUE_CAPACITY, r -> {
            Thread t = new Thread(r, "esql-disk-cache-reader-" + readThreadId.incrementAndGet());
            t.setDaemon(true);
            return t;
        }, new ThreadContext(Settings.EMPTY), EsExecutors.TaskTrackingConfig.DO_NOT_TRACK);

        this.writerThread = new Thread(this::runWriterLoop, "esql-disk-cache-writer");
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }

    private static long positive(long value, String name) {
        if (value <= 0L) {
            throw new IllegalArgumentException(name + " must be positive, got [" + value + "]");
        }
        return value;
    }

    private static FileChannel openDefaultChannel(Path path) throws IOException {
        return FileChannel.open(
            path,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.READ,
            StandardOpenOption.WRITE
        );
    }

    static void wipeExistingSlabs(Path dir, SlabDeleter deleter) throws IOException {
        wipePrefix(dir, "slab-*.bin", deleter);
        wipePrefix(dir, "meta-slab-*.bin", deleter);
        wipePrefix(dir, "data-slab-*.bin", deleter);
    }

    private static void wipePrefix(Path dir, String glob, SlabDeleter deleter) throws IOException {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, glob)) {
            wipeExistingSlabs(stream, deleter);
        }
    }

    static void wipeExistingSlabs(DirectoryStream<Path> stream, SlabDeleter deleter) throws IOException {
        try {
            for (Path existing : stream) {
                deleter.deleteIfExists(existing);
            }
        } catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
    }

    /**
     * Writes all remaining bytes of {@code src} at the exclusively writer-owned channel position
     * via {@link Channels#writeToChannel(ByteBuffer, java.nio.channels.WritableByteChannel)}.
     * Readers always use positional {@link Channels#readFromFileChannel}, which never alters
     * the channel position.
     */
    static void writeFully(FileChannel channel, ByteBuffer src, long offset) throws IOException {
        channel.position(offset);
        Channels.writeToChannel(src, channel);
    }

    private static boolean isLocalFileKey(@Nullable FooterByteCache.Key key) {
        return key != null && key.path() != null && key.path().regionMatches(true, 0, "file:", 0, 5);
    }

    private boolean isExpired(SlabSlot slot) {
        return isExpired(slot.hasExpiry, slot.expiresAtNanos);
    }

    private boolean isExpired(boolean hasExpiry, long expiresAtNanos) {
        return hasExpiry && (nanoClock.getAsLong() - expiresAtNanos) >= 0L;
    }

    boolean isClosed() {
        return closed.get();
    }

    /** Returns {@code true} only if {@code lease}'s exact slot is still live, unexpired, and indexed. */
    boolean isLeaseCurrent(ReadLease lease) {
        return lease != null && closed.get() == false && index.get(lease.key) == lease.slot && isExpired(lease.slot) == false;
    }

    /** Returns {@code true} if {@code key} is currently indexed, unexpired, and carries a ticket {@code >= ticket}. */
    boolean hasLiveSlotWithTicketAtLeast(Object key, long ticket) {
        if (key == null || ticket <= 0L || closed.get()) {
            return false;
        }
        SlabSlot slot = index.get(key);
        return slot != null && isExpired(slot) == false && slot.ticket >= ticket;
    }

    /** Returns {@code true} if {@code key} is currently indexed, unexpired, and the cache is open. */
    boolean hasEntry(RangeKey key) {
        if (key == null || dataRing == null || closed.get()) {
            return false;
        }
        SlabSlot slot = index.get(key);
        return slot != null && isExpired(slot) == false;
    }

    /** Returns {@code true} if block {@code key} is currently indexed, unexpired, and the cache is open. */
    boolean hasBlockEntry(BlockKey key) {
        if (key == null || dataRing == null || closed.get()) {
            return false;
        }
        SlabSlot slot = index.get(key);
        return slot != null && isExpired(slot) == false;
    }

    public int blockSizeBytes() {
        return blockSizeBytes;
    }

    boolean isDataRingEnabled() {
        return dataRing != null;
    }

    /** Records a range lookup miss. */
    void recordMiss() {
        misses.incrementAndGet();
        metrics.recordDiskCacheMiss(true);
    }

    void recordDataBytesFromSource(long bytes) {
        metrics.recordDiskCacheBytesFromSource(true, bytes);
    }

    void recordDataBypass(String reason, long bytes) {
        metrics.recordDiskCacheBypass(reason, bytes);
    }

    void recordBlockHit() {
        blockHits.incrementAndGet();
    }

    /**
     * Records a partial block-hit request and any alignment-expansion bytes. Callers attribute the
     * backing-storage miss centrally once per request when dispatching a miss/fallback GET via
     * {@link #recordDataFallbackMiss(DiskCacheStatsCounters)}.
     */
    void recordBlockPartialHit(long extraBytes) {
        blockPartialHits.incrementAndGet();
        if (extraBytes > 0L) {
            alignExpandExtraBytes.addAndGet(extraBytes);
        }
    }

    /**
     * Records a single data-cache miss across global, APM, and optional per-query profile counters
     * for partial-hit, evicted-lease, corrupt-slot, or read-error fallback GETs without touching
     * {@code blockMisses} or alignment-expansion counters.
     */
    void recordDataFallbackMiss(@Nullable DiskCacheStatsCounters stats) {
        misses.incrementAndGet();
        recordMiss(stats, Kind.DATA);
    }

    void recordBlockMiss(long extraBytes) {
        recordBlockMiss(extraBytes, null);
    }

    void recordBlockMiss(long extraBytes, @Nullable DiskCacheStatsCounters stats) {
        blockMisses.incrementAndGet();
        misses.incrementAndGet();
        recordMiss(stats, Kind.DATA);
        if (extraBytes > 0L) {
            alignExpandExtraBytes.addAndGet(extraBytes);
        }
    }

    void recordRangeFallbackHit() {
        rangeFallbackHits.incrementAndGet();
    }

    void recordRangeFallbackMiss() {
        recordRangeFallbackMiss(null);
    }

    void recordRangeFallbackMiss(@Nullable DiskCacheStatsCounters stats) {
        rangeFallbackMisses.incrementAndGet();
        misses.incrementAndGet();
        recordMiss(stats, Kind.DATA);
    }

    void recordOversizedBypass() {
        oversizedBypasses.incrementAndGet();
    }

    void recordOversizedBypass(long length, @Nullable DiskCacheStatsCounters stats) {
        oversizedBypasses.incrementAndGet();
        if (stats != null) {
            stats.recordDataBypassOversized(length);
        }
        metrics.recordDiskCacheBypass(ExternalSourceMetrics.CACHE_BYPASS_OVERSIZED, length);
    }

    /** Submits a disk hit {@code pread} onto the dedicated bounded disk-read executor. */
    void submitRead(ReadTask task) {
        if (closed.get()) {
            throw new RejectedExecutionException("disk cache is closed");
        }
        pendingReads.add(task);
        if (closed.get()) {
            if (pendingReads.remove(task)) {
                throw new RejectedExecutionException("disk cache is closed");
            }
            return;
        }
        try {
            readExecutor.execute(() -> {
                pendingReads.remove(task);
                task.run();
            });
        } catch (RejectedExecutionException e) {
            if (pendingReads.remove(task)) {
                throw e;
            }
        } catch (Throwable t) {
            if (pendingReads.remove(task)) {
                throw t;
            }
        }
    }

    // === ExternalByteCache (footer) API ===

    @Override
    @Nullable
    public byte[] get(FooterByteCache.Key key) {
        if (isLocalFileKey(key)) {
            return null;
        }
        return getMetadata(key);
    }

    /** Reads a typed {@link Kind#METADATA} entry by key. */
    @Nullable
    public byte[] getMetadata(Object key) {
        return getMetadata(key, true);
    }

    @Nullable
    private byte[] getMetadata(Object key, boolean recordMissOnAbsent) {
        DiskCacheStatsCounters stats = currentPlanningDiskCacheStats();
        ReadLease lease = tryAcquireReadInternal(key, Kind.METADATA, stats, recordMissOnAbsent);
        if (lease == null) {
            return null;
        }
        try {
            byte[] dst = new byte[lease.length()];
            if (readInto(lease, ByteBuffer.wrap(dst), stats, recordMissOnAbsent)) {
                return dst;
            }
            if (recordMissOnAbsent && stats != null) {
                stats.recordMetadataMiss();
            }
            return null;
        } finally {
            lease.close();
        }
    }

    @Override
    public void put(FooterByteCache.Key key, byte[] bytes) {
        if (key == null || isLocalFileKey(key) || bytes == null || bytes.length == 0 || closed.get()) {
            return;
        }
        DiskCacheStatsCounters stats = currentPlanningDiskCacheStats();
        recordMetadataBytesFromSource(stats, bytes.length);
        if (bytes.length > metaRing.maxEntryBytes) {
            return;
        }
        offerCopyAsync(key, Kind.METADATA, ByteBuffer.wrap(bytes), false, 0L, null, captureFooterInsertionCallback(), stats);
    }

    /**
     * Always returns {@code false} for asynchronous disk writes so callers (such as
     * {@link FooterByteCache#put}) never credit queued/dropped writes or double-count insertions.
     * Newly absent entries are attributed strictly once post-write inside {@code publishLock}.
     */
    @Override
    public boolean putWithResult(FooterByteCache.Key key, byte[] bytes) {
        put(key, bytes);
        return false;
    }

    @Override
    public byte[] getOrLoad(FooterByteCache.Key key, CacheLoader<FooterByteCache.Key, byte[]> loader) throws ExecutionException {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(loader, "loader must not be null");
        if (isLocalFileKey(key)) {
            return loadWithoutCaching(key, loader);
        }
        byte[] cached = get(key);
        if (cached != null) {
            return cached;
        }
        CompletableFuture<byte[]> created = new CompletableFuture<>();
        CompletableFuture<byte[]> existing = inFlightFooters.putIfAbsent(key, created);
        if (existing != null) {
            return awaitFooter(existing);
        }
        try {
            Consumer<FooterByteCache.Key> hook = beforeFooterRecheckForTests;
            if (hook != null) {
                hook.accept(key);
            }
            byte[] rechecked = getMetadata(key, false);
            if (rechecked != null) {
                created.complete(rechecked);
                return rechecked;
            }
            byte[] loaded = loader.load(key);
            if (loaded == null) {
                throw new NullPointerException("loader returned null for key [" + key + "]");
            }
            DiskCacheStatsCounters stats = currentPlanningDiskCacheStats();
            recordMetadataBytesFromSource(stats, loaded.length);
            if (loaded.length > 0 && loaded.length <= metaRing.maxEntryBytes && closed.get() == false) {
                offerCopyAsync(key, Kind.METADATA, ByteBuffer.wrap(loaded), false, 0L, null, captureFooterInsertionCallback(), stats);
            }
            created.complete(loaded);
            return loaded;
        } catch (Error err) {
            created.completeExceptionally(err);
            throw err;
        } catch (ExecutionException ee) {
            created.completeExceptionally(ee.getCause() != null ? ee.getCause() : ee);
            throw ee;
        } catch (Throwable t) {
            created.completeExceptionally(t);
            throw new ExecutionException(t);
        } finally {
            inFlightFooters.remove(key, created);
        }
    }

    @Nullable
    private static Runnable captureFooterInsertionCallback() {
        CacheInsertionObserver observer = CacheInsertionObserver.current();
        if (observer == null) {
            return null;
        }
        return observer::onFooterBytesInserted;
    }

    private static byte[] loadWithoutCaching(FooterByteCache.Key key, CacheLoader<FooterByteCache.Key, byte[]> loader)
        throws ExecutionException {
        final byte[] loaded;
        try {
            loaded = loader.load(key);
        } catch (ExecutionException e) {
            throw e;
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            throw new ExecutionException(t);
        }
        if (loaded == null) {
            throw new ExecutionException(new NullPointerException("loader returned null for key [" + key + "]"));
        }
        return loaded;
    }

    private static byte[] awaitFooter(CompletableFuture<byte[]> future) throws ExecutionException {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ExecutionException(e);
        } catch (ExecutionException e) {
            throw e;
        }
    }

    /** Linearizably invalidates a single key across both {@link #index} and in-flight writes. */
    public void invalidate(Object key) {
        if (key == null) {
            return;
        }
        synchronized (publishLock) {
            List<PendingWrite> pending = activeWrites.get(key);
            if (pending != null) {
                for (PendingWrite pw : pending) {
                    pw.cancelled = true;
                }
            }
            SlabSlot removed = index.remove(key);
            if (removed != null) {
                liveIndexedBytes.addAndGet(-removed.length);
            }
        }
    }

    /**
     * Linearizably invalidates every key matched by {@code keyPredicate} across both
     * {@link #index} and in-flight writes without affecting other namespaces in the shared ring.
     */
    public void invalidateMatching(Predicate<Object> keyPredicate) {
        if (keyPredicate == null) {
            return;
        }
        synchronized (publishLock) {
            for (Map.Entry<Object, List<PendingWrite>> entry : activeWrites.entrySet()) {
                if (keyPredicate.test(entry.getKey())) {
                    for (PendingWrite pw : entry.getValue()) {
                        pw.cancelled = true;
                    }
                }
            }
            Iterator<Map.Entry<Object, SlabSlot>> it = index.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Object, SlabSlot> entry = it.next();
                if (keyPredicate.test(entry.getKey())) {
                    liveIndexedBytes.addAndGet(-entry.getValue().length);
                    it.remove();
                }
            }
        }
    }

    /**
     * Immediately clears visibility of all indexed entries and cancels all pending/in-flight writes
     * (retire-only, never relocating). The single writer thread closes and unlinks retired slabs.
     */
    @Override
    public void invalidateAll() {
        synchronized (publishLock) {
            requestedRetireEpoch.incrementAndGet();
            for (List<PendingWrite> list : activeWrites.values()) {
                for (PendingWrite pw : list) {
                    pw.cancelled = true;
                }
            }
            index.clear();
            liveIndexedBytes.set(0L);
        }
        if (doorkeeper != null) {
            doorkeeper.clear();
        }
    }

    @Override
    public long weightBytes() {
        return liveIndexedBytes.get();
    }

    /** Live indexed bytes currently reachable in {@link #index}. */
    public long liveIndexedBytes() {
        return liveIndexedBytes.get();
    }

    /** Total physical bytes reserved by slab files across both rings (including pinned retired slabs). */
    public long physicalDiskBytes() {
        long metaBytes = (long) metaRing.physicalSlabCount.get() * metaRing.slabSizeBytes;
        long dataBytes = dataRing != null ? (long) dataRing.physicalSlabCount.get() * dataRing.slabSizeBytes : 0L;
        return metaBytes + dataBytes;
    }

    @Override
    public long maxWeightBytes() {
        long metaMax = (long) metaRing.maxSlabs * metaRing.slabSizeBytes;
        long dataMax = dataRing != null ? (long) dataRing.maxSlabs * dataRing.slabSizeBytes : 0L;
        return metaMax + dataMax;
    }

    @Override
    public long maxEntryBytes() {
        return dataRing != null ? Math.min(metaRing.maxEntryBytes, dataRing.maxEntryBytes) : metaRing.maxEntryBytes;
    }

    public long metaMaxEntryBytes() {
        return metaRing.maxEntryBytes;
    }

    @Override
    public boolean isHeapBacked() {
        return false;
    }

    @Override
    public boolean isUnderWritePressure() {
        if (pendingWriteBytes.get() >= Math.max(1L, maxPendingWriteBytes / 2L)) {
            return true;
        }
        if (writeQueue.size() >= Math.max(1, queueCapacity / 2)) {
            return true;
        }
        return hasPressureEvent.get() && (nanoClock.getAsLong() - lastPressureEventNanos.get()) < pressureWindowNanos;
    }

    @Nullable
    private static DiskCacheStatsCounters currentPlanningDiskCacheStats() {
        ExternalPlanningIo io = ExternalPlanningIo.current();
        return io == null ? null : io.diskCacheStats();
    }

    private void recordHit(@Nullable DiskCacheStatsCounters stats, Kind kind, long bytes) {
        boolean isData = kind == Kind.DATA;
        metrics.recordDiskCacheHit(isData, bytes);
        if (stats == null) {
            return;
        }
        if (isData) {
            stats.recordDataHit(bytes);
        } else {
            stats.recordMetadataHit(bytes);
        }
    }

    @Override
    public void recordMetadataBytesFromSource(@Nullable FooterByteCache.Key key, long bytes) {
        if (key == null || isLocalFileKey(key) || bytes <= 0L || closed.get()) {
            return;
        }
        recordMetadataBytesFromSource(currentPlanningDiskCacheStats(), bytes);
    }

    private void recordMetadataBytesFromSource(@Nullable DiskCacheStatsCounters stats, long bytes) {
        if (stats != null) {
            stats.recordMetadataBytesFromSource(bytes);
        }
        metrics.recordDiskCacheBytesFromSource(false, bytes);
    }

    private void recordMiss(@Nullable DiskCacheStatsCounters stats, Kind kind) {
        boolean isData = kind == Kind.DATA;
        metrics.recordDiskCacheMiss(isData);
        if (stats == null) {
            return;
        }
        if (isData) {
            stats.recordDataMiss();
        } else {
            stats.recordMetadataMiss();
        }
    }

    private void recordDrop(@Nullable DiskCacheStatsCounters stats, Kind kind) {
        boolean isData = kind == Kind.DATA;
        metrics.recordDiskCacheDrop(isData);
        if (stats == null) {
            return;
        }
        if (isData) {
            stats.recordDataDropped();
        } else {
            stats.recordMetadataDropped();
        }
    }

    private void recordWrite(@Nullable DiskCacheStatsCounters stats, Kind kind, int bytes) {
        boolean isData = kind == Kind.DATA;
        metrics.recordDiskCacheWrite(isData, bytes);
        if (stats == null) {
            return;
        }
        if (isData) {
            stats.recordDataWrite(bytes);
        } else {
            stats.recordMetadataWrite(bytes);
        }
    }

    private void recordEviction(@Nullable DiskCacheStatsCounters stats, Kind kind) {
        boolean isData = kind == Kind.DATA;
        metrics.recordDiskCacheEviction(isData);
        if (stats == null) {
            return;
        }
        if (isData) {
            stats.recordDataEviction();
        } else {
            stats.recordMetadataEviction();
        }
    }

    private void recordPressureEvent() {
        lastPressureEventNanos.set(nanoClock.getAsLong());
        hasPressureEvent.set(true);
    }

    // === Range-read & PR4 streaming/metadata API ===

    @Nullable
    public ReadLease tryAcquireRead(RangeKey key) {
        return tryAcquireRead(key, null);
    }

    @Nullable
    public ReadLease tryAcquireRead(RangeKey key, @Nullable DiskCacheStatsCounters stats) {
        if (dataRing == null) {
            return null;
        }
        return tryAcquireReadInternal(key, Kind.DATA, stats, true);
    }

    /** Acquires a read lease for a {@link BlockKey} without incrementing global {@code misses}. */
    @Nullable
    public ReadLease tryAcquireRead(BlockKey key) {
        return tryAcquireRead(key, null);
    }

    /** Acquires a read lease for a {@link BlockKey} without incrementing global {@code misses}. */
    @Nullable
    public ReadLease tryAcquireRead(BlockKey key, @Nullable DiskCacheStatsCounters stats) {
        if (dataRing == null) {
            return null;
        }
        return tryAcquireReadInternal(key, Kind.DATA, stats, false);
    }

    @Nullable
    public ReadLease tryAcquireMetadataRead(Object key) {
        return tryAcquireReadInternal(key, Kind.METADATA, currentPlanningDiskCacheStats(), true);
    }

    @Nullable
    private ReadLease tryAcquireReadInternal(Object key, Kind kind, @Nullable DiskCacheStatsCounters stats, boolean recordMissOnAbsent) {
        if (key == null || closed.get()) {
            return null;
        }
        SlabSlot slot = index.get(key);
        if (slot == null) {
            if (recordMissOnAbsent) {
                misses.incrementAndGet();
                recordMiss(stats, kind);
            }
            return null;
        }
        if (isExpired(slot)) {
            removeSlotExact(key, slot);
            if (recordMissOnAbsent) {
                misses.incrementAndGet();
                recordMiss(stats, kind);
            }
            return null;
        }
        Slab slab = slabs.get(slot.slabId);
        if (slab == null || slab.tryIncRef() == false) {
            removeSlotExact(key, slot);
            if (recordMissOnAbsent) {
                misses.incrementAndGet();
                recordMiss(stats, kind);
            }
            return null;
        }
        return new ReadLease(key, slot, slab, stats);
    }

    /**
     * Opens a chunked cursor owning {@code lease.close()}. Closes {@code lease} on constructor
     * failure, EOF, verification error, and early close.
     */
    public VerifiedChunkReader openChunkReader(ReadLease lease) throws IOException {
        return new VerifiedChunkReader(lease);
    }

    /**
     * Performs a lock-free positional {@code FileChannel.read} ({@code pread}) into {@code dst}
     * and verifies the entry's {@link CRC32C}. Sets the slot's second-chance hit bit on success.
     */
    public boolean readInto(ReadLease lease, ByteBuffer dst) {
        return readInto(lease, dst, null);
    }

    /**
     * Performs a lock-free positional {@code FileChannel.read} ({@code pread}) into {@code dst}
     * and verifies the entry's {@link CRC32C}. Sets the slot's second-chance hit bit on success
     * and attributes the hit to {@code stats} when supplied.
     */
    public boolean readInto(ReadLease lease, ByteBuffer dst, @Nullable DiskCacheStatsCounters stats) {
        return readInto(lease, dst, stats, true);
    }

    private boolean readInto(ReadLease lease, ByteBuffer dst, @Nullable DiskCacheStatsCounters stats, boolean recordMissOnFailure) {
        int startPos = dst.position();
        int expectedLen = lease.slot.length;
        if (dst.remaining() < expectedLen) {
            throw new IllegalArgumentException(
                "destination buffer too small: remaining [" + dst.remaining() + "] < entry length [" + expectedLen + "]"
            );
        }
        long committed = lease.slab.committedBytes;
        if (lease.slot.offset < 0 || expectedLen <= 0 || committed < expectedLen || lease.slot.offset > committed - expectedLen) {
            handleCorruptOrIoError(
                lease,
                "slot bounds [" + lease.slot.offset + "+" + expectedLen + "] exceed committed [" + committed + "]",
                recordMissOnFailure
            );
            return false;
        }
        int savedLimit = dst.limit();
        dst.limit(startPos + expectedLen);
        try {
            long fileOffset = lease.slot.offset;
            int read = Channels.readFromFileChannel(lease.slab.channel, fileOffset, dst);
            if (read != expectedLen) {
                handleCorruptOrIoError(
                    lease,
                    "short read at offset [" + fileOffset + "]: got " + read + " of " + expectedLen,
                    recordMissOnFailure
                );
                return false;
            }
            ByteBuffer readSlice = dst.duplicate();
            readSlice.position(startPos).limit(startPos + expectedLen);
            int actualCrc = computeCrc32c(readSlice);
            if (actualCrc != lease.slot.crc32c) {
                handleCorruptOrIoError(
                    lease,
                    "CRC32C mismatch for slot ["
                        + lease.slot.slabId
                        + "@"
                        + fileOffset
                        + "]: expected "
                        + lease.slot.crc32c
                        + ", actual "
                        + actualCrc,
                    recordMissOnFailure
                );
                return false;
            }
            lease.slot.hit = true;
            hits.incrementAndGet();
            recordHit(stats, lease.slot.kind, expectedLen);
            return true;
        } catch (IOException e) {
            handleCorruptOrIoError(lease, e.getMessage(), recordMissOnFailure);
            return false;
        } finally {
            dst.limit(savedLimit);
        }
    }

    /**
     * Reads {@code [sliceOffset, sliceOffset + sliceLength)} from a {@link ReadLease} after
     * verifying {@link CRC32C} over the full stored slot. Partial hits deliberately read and verify
     * the entire slot because the stored CRC32C covers the whole slot (retained by necessity for
     * data integrity). Full-block reads delegate straight to {@link #readInto(ReadLease, ByteBuffer)}
     * with zero extra allocation or copy. Partial-slice scratch buffers are allocated via
     * {@link DirectBufferFactory#allocateWritableWindow(int)} and released strictly through
     * {@code scratchFactory} so all memory stays breaker-tracked (zero untracked direct buffers)
     * and oversized, oddly-limited, or read-only factory buffers cannot corrupt reads.
     */
    public boolean readSliceInto(ReadLease lease, int sliceOffset, int sliceLength, ByteBuffer dst, DirectBufferFactory scratchFactory) {
        return readSliceInto(lease, sliceOffset, sliceLength, dst, scratchFactory, null);
    }

    /**
     * Reads {@code [sliceOffset, sliceOffset + sliceLength)} from a {@link ReadLease} after
     * verifying {@link CRC32C} over the full stored slot, attributing hits and hit bytes to
     * {@code stats} when supplied.
     */
    public boolean readSliceInto(
        ReadLease lease,
        int sliceOffset,
        int sliceLength,
        ByteBuffer dst,
        DirectBufferFactory scratchFactory,
        @Nullable DiskCacheStatsCounters stats
    ) {
        return readSliceInto(lease, sliceOffset, sliceLength, dst, scratchFactory, stats, true);
    }

    /**
     * Reads {@code [sliceOffset, sliceOffset + sliceLength)} from a {@link ReadLease} after
     * verifying {@link CRC32C} over the full stored slot. When {@code recordMissOnFailure} is
     * {@code false}, corrupt/short/IO failures still evict the slot and bump
     * {@code corruptOrIoErrors} so callers performing fallback GETs own miss attribution once.
     */
    boolean readSliceInto(
        ReadLease lease,
        int sliceOffset,
        int sliceLength,
        ByteBuffer dst,
        DirectBufferFactory scratchFactory,
        @Nullable DiskCacheStatsCounters stats,
        boolean recordMissOnFailure
    ) {
        int expectedLen = lease.slot.length;
        if (sliceOffset < 0 || sliceLength < 0 || sliceLength > expectedLen || sliceOffset > expectedLen - sliceLength) {
            throw new IllegalArgumentException(
                "invalid slice [" + sliceOffset + ", +" + sliceLength + "] for slot length [" + expectedLen + "]"
            );
        }
        if (dst.remaining() < sliceLength) {
            throw new IllegalArgumentException(
                "destination buffer too small: remaining [" + dst.remaining() + "] < slice length [" + sliceLength + "]"
            );
        }
        if (sliceOffset == 0 && sliceLength == expectedLen) {
            return readInto(lease, dst, stats, recordMissOnFailure);
        }
        long committed = lease.slab.committedBytes;
        if (lease.slot.offset < 0 || expectedLen <= 0 || committed < expectedLen || lease.slot.offset > committed - expectedLen) {
            handleCorruptOrIoError(
                lease,
                "slot bounds [" + lease.slot.offset + "+" + expectedLen + "] exceed committed [" + committed + "]",
                recordMissOnFailure
            );
            return false;
        }
        final DirectReadBuffer scratchBuf;
        try {
            scratchBuf = scratchFactory.allocateWritableWindow(expectedLen);
        } catch (IOException e) {
            logger.debug("disk cache scratch allocation failed for slot [{}@{}]; failing open", lease.slot.slabId, lease.slot.offset, e);
            return false;
        }
        try (scratchBuf) {
            ByteBuffer scratch = scratchBuf.buffer().duplicate();
            int scratchStart = scratch.position();
            long fileOffset = lease.slot.offset;
            int read = Channels.readFromFileChannel(lease.slab.channel, fileOffset, scratch);
            if (read != expectedLen) {
                handleCorruptOrIoError(
                    lease,
                    "short read at offset [" + fileOffset + "]: got " + read + " of " + expectedLen,
                    recordMissOnFailure
                );
                return false;
            }
            scratch.position(scratchStart).limit(scratchStart + expectedLen);
            int actualCrc = computeCrc32c(scratch.duplicate());
            if (actualCrc != lease.slot.crc32c) {
                handleCorruptOrIoError(
                    lease,
                    "CRC32C mismatch for slot ["
                        + lease.slot.slabId
                        + "@"
                        + fileOffset
                        + "]: expected "
                        + lease.slot.crc32c
                        + ", actual "
                        + actualCrc,
                    recordMissOnFailure
                );
                return false;
            }
            if (sliceLength > 0) {
                scratch.position(scratchStart + sliceOffset).limit(scratchStart + sliceOffset + sliceLength);
                dst.put(scratch);
            }
            lease.slot.hit = true;
            hits.incrementAndGet();
            recordHit(stats, lease.slot.kind, sliceLength);
            return true;
        } catch (IOException e) {
            handleCorruptOrIoError(lease, e.getMessage(), recordMissOnFailure);
            return false;
        }
    }

    public boolean getInto(RangeKey key, ByteBuffer dst) {
        ReadLease lease = tryAcquireRead(key);
        if (lease == null) {
            return false;
        }
        try {
            return readInto(lease, dst);
        } finally {
            lease.close();
        }
    }

    /**
     * Enqueues a non-blocking async write for {@code bytes} under {@link RangeKey}. Applies the
     * linearized 2-stage rotating Bloom doorkeeper before copying or queueing.
     */
    public boolean offerAsync(RangeKey key, byte[] bytes) {
        if (dataRing == null
            || key == null
            || bytes == null
            || bytes.length != key.length()
            || bytes.length > dataRing.maxEntryBytes
            || closed.get()) {
            return false;
        }
        if (admitDataKey(key) == false) {
            doorkeeperRejects.incrementAndGet();
            metrics.recordDiskCacheNotAdmitted(true);
            return false;
        }
        return offerCopyAsync(key, Kind.DATA, ByteBuffer.wrap(bytes), false, 0L, null, null, null);
    }

    /**
     * Enqueues a non-blocking async write for the remaining bytes of {@code src} under
     * {@link RangeKey}. Applies the doorkeeper and pending-write cap before allocating a copy.
     */
    public boolean offerAsync(RangeKey key, ByteBuffer src) {
        return offerAsync(key, src, null);
    }

    /**
     * Enqueues a non-blocking async write for the remaining bytes of {@code src} under
     * {@link RangeKey}, attributing doorkeeper rejects, drops, committed writes, and triggered
     * evictions to {@code stats} when supplied.
     */
    public boolean offerAsync(RangeKey key, ByteBuffer src, @Nullable DiskCacheStatsCounters stats) {
        if (dataRing == null
            || key == null
            || src == null
            || src.remaining() != key.length()
            || key.length() > dataRing.maxEntryBytes
            || closed.get()) {
            return false;
        }
        if (admitDataKey(key) == false) {
            doorkeeperRejects.incrementAndGet();
            metrics.recordDiskCacheNotAdmitted(true);
            if (stats != null) {
                stats.recordDataNotAdmitted();
            }
            return false;
        }
        return offerCopyAsync(key, Kind.DATA, src, false, 0L, null, null, stats);
    }

    /** Enqueues a typed {@link Kind#METADATA} entry with optional monotonic TTL and publish fence. */
    public boolean offerMetadataAsync(
        Object key,
        byte[] bytes,
        long ttlNanos,
        @Nullable PublishAction publishAction,
        @Nullable Runnable onCommittedInsert
    ) {
        if (key == null || bytes == null || bytes.length == 0 || bytes.length > metaRing.maxEntryBytes || closed.get()) {
            return false;
        }
        boolean hasExpiry = ttlNanos > 0L;
        long expiresAtNanos = hasExpiry ? nanoClock.getAsLong() + ttlNanos : 0L;
        return offerCopyAsync(
            key,
            Kind.METADATA,
            ByteBuffer.wrap(bytes),
            hasExpiry,
            expiresAtNanos,
            publishAction,
            onCommittedInsert,
            currentPlanningDiskCacheStats()
        );
    }

    /**
     * Enqueues a streaming {@link Kind#METADATA} write using a fixed 64 KiB scratch buffer and
     * {@link CountingBoundedSink}. Reserves both encoded {@code pendingWriteBytes} and dedicated
     * atomic streaming producer caps ({@code pendingStreamingProducers} and
     * {@code pendingStreamingHeapBytes}) before retaining {@code producer}, releasing all
     * reservations on every exit path (success, failure, drop, cancel, shutdown).
     */
    public boolean offerStreamingAsync(
        Object key,
        int exactLength,
        long estimatedProducerHeapBytes,
        long expiresAtNanos,
        @Nullable PublishAction publishAction,
        StreamingWriter producer
    ) {
        return offerStreamingAsync(
            key,
            exactLength,
            estimatedProducerHeapBytes,
            expiresAtNanos != 0L,
            expiresAtNanos,
            0L,
            publishAction,
            producer
        );
    }

    boolean offerStreamingAsync(
        Object key,
        int exactLength,
        long estimatedProducerHeapBytes,
        boolean hasExpiry,
        long expiresAtNanos,
        long ticket,
        @Nullable PublishAction publishAction,
        StreamingWriter producer
    ) {
        if (key == null
            || producer == null
            || exactLength <= 0
            || exactLength > metaRing.maxEntryBytes
            || estimatedProducerHeapBytes < 0L
            || closed.get()) {
            return false;
        }
        DiskCacheStatsCounters stats = currentPlanningDiskCacheStats();
        if (tryReserveWriteBytes(exactLength) == false) {
            drops.incrementAndGet();
            recordDrop(stats, Kind.METADATA);
            return false;
        }
        if (tryReserveStreamingBudget(estimatedProducerHeapBytes) == false) {
            pendingWriteBytes.addAndGet(-exactLength);
            drops.incrementAndGet();
            recordDrop(stats, Kind.METADATA);
            return false;
        }
        boolean enqueued = false;
        WriteTask task = null;
        try {
            synchronized (publishLock) {
                if (closed.get()) {
                    drops.incrementAndGet();
                    recordDrop(stats, Kind.METADATA);
                    return false;
                }
                PendingWrite pw = new PendingWrite(key);
                activeWrites.computeIfAbsent(key, k -> new ArrayList<>(1)).add(pw);
                task = new WriteTask(
                    key,
                    Kind.METADATA,
                    null,
                    exactLength,
                    hasExpiry,
                    expiresAtNanos,
                    ticket,
                    pw,
                    requestedRetireEpoch.get(),
                    publishAction,
                    null,
                    producer,
                    estimatedProducerHeapBytes,
                    stats
                );
                if (writeQueue.offer(task)) {
                    enqueued = true;
                    return true;
                }
                removePendingWriteLocked(pw);
                drops.incrementAndGet();
                recordDrop(stats, Kind.METADATA);
                return false;
            }
        } finally {
            if (enqueued == false) {
                pendingWriteBytes.addAndGet(-exactLength);
                releaseStreamingBudget(estimatedProducerHeapBytes);
            }
        }
    }

    /**
     * Enqueues a non-blocking async write for a fixed-size {@link BlockKey} using the existing
     * bounded on-heap staging path (off-heap staging with breaker charging is a follow-up). Skips
     * immediately when {@code key} is already indexed and live or has an active queued write, then
     * applies the rotating Bloom doorkeeper before copying or enqueueing.
     */
    public boolean offerBlockAsync(BlockKey key, ByteBuffer src) {
        return offerBlockAsync(key, src, null);
    }

    /**
     * Enqueues a non-blocking async write for {@code src} under {@link BlockKey}, attributing
     * doorkeeper rejects, drops, committed writes, and triggered evictions to {@code stats} when
     * supplied.
     */
    public boolean offerBlockAsync(BlockKey key, ByteBuffer src, @Nullable DiskCacheStatsCounters stats) {
        if (dataRing == null || key == null || src == null || closed.get()) {
            return false;
        }
        int len = src.remaining();
        if (len <= 0 || len > blockSizeBytes || len > dataRing.maxEntryBytes) {
            return false;
        }
        if (key.blockIndex() * (long) blockSizeBytes >= key.fileLength()) {
            return false;
        }
        if (len != BlockReadPlanner.expectedBlockLength(key.blockIndex(), key.fileLength(), blockSizeBytes)) {
            return false;
        }
        if (hasBlockEntry(key)) {
            return false;
        }
        if (admitBlockKey(key) == false) {
            doorkeeperRejects.incrementAndGet();
            metrics.recordDiskCacheNotAdmitted(true);
            if (stats != null) {
                stats.recordDataNotAdmitted();
            }
            return false;
        }
        return offerCopyAsync(key, Kind.DATA, src, false, 0L, null, null, stats, true);
    }

    private boolean admitDataKey(RangeKey key) {
        return doorkeeper == null || doorkeeper.shouldAdmit(key);
    }

    private boolean admitBlockKey(BlockKey key) {
        return doorkeeper == null || doorkeeper.shouldAdmit(key);
    }

    private boolean offerCopyAsync(
        Object key,
        Kind kind,
        ByteBuffer src,
        boolean hasExpiry,
        long expiresAtNanos,
        @Nullable PublishAction publishAction,
        @Nullable Runnable onCommittedInsert,
        @Nullable DiskCacheStatsCounters stats
    ) {
        return offerCopyAsync(key, kind, src, hasExpiry, expiresAtNanos, publishAction, onCommittedInsert, stats, false);
    }

    private boolean offerCopyAsync(
        Object key,
        Kind kind,
        ByteBuffer src,
        boolean hasExpiry,
        long expiresAtNanos,
        @Nullable PublishAction publishAction,
        @Nullable Runnable onCommittedInsert,
        @Nullable DiskCacheStatsCounters stats,
        boolean skipIfLiveOrPending
    ) {
        SlabRing ring = ringFor(kind);
        if (ring == null) {
            return false;
        }
        int len = src.remaining();
        if (len <= 0 || len > ring.maxEntryBytes || closed.get()) {
            return false;
        }
        if (skipIfLiveOrPending) {
            synchronized (publishLock) {
                if (hasLiveEntryLocked(key) || activeWrites.containsKey(key)) {
                    return false;
                }
            }
        }
        if (tryReserveWriteBytes(len) == false) {
            drops.incrementAndGet();
            recordDrop(stats, kind);
            return false;
        }
        boolean enqueued = false;
        try {
            byte[] copy = new byte[len];
            src.duplicate().get(copy);
            synchronized (publishLock) {
                if (closed.get()) {
                    drops.incrementAndGet();
                    recordDrop(stats, kind);
                    return false;
                }
                if (skipIfLiveOrPending && (hasLiveEntryLocked(key) || activeWrites.containsKey(key))) {
                    return false;
                }
                PendingWrite pw = new PendingWrite(key);
                activeWrites.computeIfAbsent(key, k -> new ArrayList<>(1)).add(pw);
                WriteTask task = new WriteTask(
                    key,
                    kind,
                    copy,
                    len,
                    hasExpiry,
                    expiresAtNanos,
                    0L,
                    pw,
                    requestedRetireEpoch.get(),
                    publishAction,
                    onCommittedInsert,
                    null,
                    0L,
                    stats
                );
                if (writeQueue.offer(task)) {
                    enqueued = true;
                    return true;
                }
                removePendingWriteLocked(pw);
                drops.incrementAndGet();
                recordDrop(stats, kind);
                return false;
            }
        } finally {
            if (enqueued == false) {
                pendingWriteBytes.addAndGet(-len);
            }
        }
    }

    private boolean hasLiveEntryLocked(Object key) {
        SlabSlot slot = index.get(key);
        return slot != null && isExpired(slot) == false;
    }

    private boolean tryReserveWriteBytes(int len) {
        while (true) {
            long current = pendingWriteBytes.get();
            if (len > maxPendingWriteBytes - current) {
                return false;
            }
            if (pendingWriteBytes.compareAndSet(current, current + len)) {
                return true;
            }
        }
    }

    private boolean tryReserveStreamingBudget(long estimatedHeapBytes) {
        synchronized (streamingBudgetLock) {
            if (pendingStreamingProducers >= maxPendingStreamingProducers) {
                return false;
            }
            if (estimatedHeapBytes > maxPendingStreamingHeapBytes - pendingStreamingHeapBytes) {
                return false;
            }
            pendingStreamingProducers++;
            pendingStreamingHeapBytes += estimatedHeapBytes;
            return true;
        }
    }

    private void releaseStreamingBudget(long estimatedHeapBytes) {
        synchronized (streamingBudgetLock) {
            pendingStreamingProducers--;
            pendingStreamingHeapBytes -= estimatedHeapBytes;
        }
    }

    private void releaseTaskResources(WriteTask task) {
        if (task.released) {
            return;
        }
        task.released = true;
        synchronized (publishLock) {
            removePendingWriteLocked(task.pendingWrite);
        }
        // Drop strong references to producer/payload closures before releasing reservations so a batch
        // still blocked on a subsequent task cannot retain more heap than the charged budget.
        boolean streaming = task.isStreaming();
        long heapBytes = task.estimatedProducerHeapBytes;
        PublishAction abortedAction = task.publishInvoked ? null : task.publishAction;
        task.streamingProducer = null;
        task.publishAction = null;
        task.onCommittedInsert = null;
        task.stats = null;
        task.bytes = null;
        pendingWriteBytes.addAndGet(-task.encodedLength);
        if (streaming) {
            releaseStreamingBudget(heapBytes);
        }
        if (abortedAction != null) {
            try {
                abortedAction.onAborted();
            } catch (RuntimeException e) {
                logger.debug("disk cache publish abort callback failed for key [{}]", task.key, e);
            }
        }
    }

    private void removePendingWriteLocked(PendingWrite pw) {
        List<PendingWrite> list = activeWrites.get(pw.key);
        if (list == null) {
            return;
        }
        list.remove(pw);
        if (list.isEmpty()) {
            activeWrites.remove(pw.key);
        }
    }

    private boolean removeSlotExact(Object key, SlabSlot slot) {
        synchronized (publishLock) {
            if (index.remove(key, slot)) {
                liveIndexedBytes.addAndGet(-slot.length);
                return true;
            }
            return false;
        }
    }

    private boolean replaceSlotExact(Object key, SlabSlot oldSlot, SlabSlot newSlot) {
        synchronized (publishLock) {
            if (closed.get()) {
                return false;
            }
            return index.replace(key, oldSlot, newSlot);
        }
    }

    private void handleCorruptOrIoError(ReadLease lease, @Nullable String reason) {
        handleCorruptOrIoError(lease, reason, true);
    }

    private void handleCorruptOrIoError(ReadLease lease, @Nullable String reason, boolean recordMiss) {
        removeSlotExact(lease.key, lease.slot);
        corruptOrIoErrors.incrementAndGet();
        if (recordMiss) {
            misses.incrementAndGet();
            recordMiss(lease.stats, lease.slot.kind);
        }
        logger.debug("disk cache read failed open for key [{}]: [{}]", lease.key, reason);
    }

    private static int computeCrc32c(ByteBuffer slice) {
        CRC32C crc = new CRC32C();
        crc.update(slice);
        return (int) crc.getValue();
    }

    @Nullable
    private SlabRing ringFor(Kind kind) {
        return kind == Kind.METADATA ? metaRing : dataRing;
    }

    // === Single background writer (sole owner of slab retirement & direct buffers) ===

    private void runWriterLoop() {
        List<WriteTask> batch = new ArrayList<>(MAX_BATCH_SIZE);
        List<WriteTask> coalesceTasks = new ArrayList<>(MAX_BATCH_SIZE);
        int[] coalesceCrcs = new int[MAX_BATCH_SIZE];
        int[] coalesceOffsets = new int[MAX_BATCH_SIZE];
        try {
            while (closed.get() == false) {
                retireAllIfRequested();
                batch.clear();
                final WriteTask first;
                try {
                    first = writeQueue.poll(WRITER_POLL_MS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    if (closed.get()) {
                        break;
                    }
                    continue;
                }
                if (first == null) {
                    continue;
                }
                batch.add(first);
                writeQueue.drainTo(batch, MAX_BATCH_SIZE - 1);
                try {
                    processBatch(batch, coalesceTasks, coalesceCrcs, coalesceOffsets);
                } finally {
                    for (WriteTask task : batch) {
                        releaseTaskResources(task);
                    }
                }
            }
        } catch (Throwable t) {
            logger.warn("unexpected failure in ES|QL disk cache writer loop", t);
        } finally {
            drainQueueAndReleaseAll();
            retireAllSlabs(metaRing);
            if (dataRing != null) {
                retireAllSlabs(dataRing);
            }
            metaRing.releaseWriterBuffers();
            if (dataRing != null) {
                dataRing.releaseWriterBuffers();
            }
            completedRetireEpoch = requestedRetireEpoch.get();
        }
    }

    private void retireAllIfRequested() {
        long target = requestedRetireEpoch.get();
        if (target > completedRetireEpoch) {
            retireAllSlabs(metaRing);
            if (dataRing != null) {
                retireAllSlabs(dataRing);
            }
            completedRetireEpoch = target;
        }
    }

    private void processBatch(List<WriteTask> batch, List<WriteTask> coalesceTasks, int[] coalesceCrcs, int[] coalesceOffsets) {
        SlabRing bufferedRing = null;
        int bufferedCount = 0;
        int bufferedBytes = 0;

        for (WriteTask task : batch) {
            retireAllIfRequested();
            if (closed.get()
                || task.pendingWrite.cancelled
                || task.epoch < requestedRetireEpoch.get()
                || isExpired(task.hasExpiry, task.expiresAtNanos)) {
                releaseTaskResources(task);
                continue;
            }
            SlabRing ring = ringFor(task.kind);
            if (ring == null) {
                releaseTaskResources(task);
                continue;
            }
            if (task.isStreaming()) {
                if (bufferedCount > 0) {
                    flushCoalesced(bufferedRing, coalesceTasks, coalesceCrcs, coalesceOffsets, bufferedCount, bufferedBytes);
                    bufferedRing = null;
                    bufferedCount = 0;
                    bufferedBytes = 0;
                }
                writeStreamingTask(ring, task);
                releaseTaskResources(task);
                continue;
            }
            ByteBuffer cbuf = ring.coalesceBuffer;
            int len = task.bytes.length;
            if (cbuf == null || len > cbuf.capacity()) {
                if (bufferedCount > 0) {
                    flushCoalesced(bufferedRing, coalesceTasks, coalesceCrcs, coalesceOffsets, bufferedCount, bufferedBytes);
                    bufferedRing = null;
                    bufferedCount = 0;
                    bufferedBytes = 0;
                }
                writeDirectTask(ring, task);
                releaseTaskResources(task);
                continue;
            }
            if (bufferedCount > 0
                && (bufferedRing != ring
                    || cbuf.remaining() < len
                    || canAppendWithoutRotation(bufferedRing, bufferedBytes + len, bufferedCount + 1) == false)) {
                flushCoalesced(bufferedRing, coalesceTasks, coalesceCrcs, coalesceOffsets, bufferedCount, bufferedBytes);
                bufferedRing = null;
                bufferedCount = 0;
                bufferedBytes = 0;
            }
            if (bufferedCount == 0) {
                bufferedRing = ring;
                cbuf.clear();
            }
            coalesceOffsets[bufferedCount] = bufferedBytes;
            coalesceCrcs[bufferedCount] = computeCrc32c(ByteBuffer.wrap(task.bytes));
            cbuf.put(task.bytes);
            coalesceTasks.add(task);
            bufferedCount++;
            bufferedBytes += len;
        }
        if (bufferedCount > 0) {
            flushCoalesced(bufferedRing, coalesceTasks, coalesceCrcs, coalesceOffsets, bufferedCount, bufferedBytes);
        }
    }

    private boolean canAppendWithoutRotation(SlabRing ring, int pendingBytes, int pendingEntries) {
        Slab active = ring.activeSlab;
        if (active == null || active.dirtyAfterFailure) {
            return false;
        }
        long limit = ring.slabSizeBytes - ring.relocationReserveBytes;
        if (active.writePos == 0L && pendingBytes <= ring.slabSizeBytes) {
            limit = ring.slabSizeBytes;
        }
        return pendingBytes <= limit - active.writePos && active.entries.size() + pendingEntries <= ring.maxSlabEntries;
    }

    private void flushCoalesced(SlabRing ring, List<WriteTask> tasks, int[] crcs, int[] relOffsets, int count, int totalBytes) {
        try {
            if (closed.get()) {
                return;
            }
            DiskCacheStatsCounters triggerStats = count > 0 ? tasks.get(count - 1).stats : null;
            Slab target = ensureActiveSlab(ring, totalBytes, count, triggerStats);
            if (target == null) {
                drops.addAndGet(count);
                for (int i = 0; i < count; i++) {
                    WriteTask dropped = tasks.get(i);
                    recordDrop(dropped.stats, dropped.kind);
                }
                return;
            }
            long preWritePos = target.writePos;
            ByteBuffer cbuf = ring.coalesceBuffer;
            cbuf.flip();
            try {
                writeFully(target.channel, cbuf, preWritePos);
            } catch (IOException e) {
                target.dirtyAfterFailure = true;
                corruptOrIoErrors.incrementAndGet();
                recordPressureEvent();
                logger.debug("disk cache coalesced flush failed for ring [{}] at offset [{}]", ring.kind, preWritePos, e);
                return;
            }
            target.writePos = preWritePos + totalBytes;
            target.committedBytes = target.writePos;
            for (int i = 0; i < count; i++) {
                WriteTask task = tasks.get(i);
                SlabSlot slot = new SlabSlot(
                    target.id,
                    preWritePos + relOffsets[i],
                    task.bytes.length,
                    crcs[i],
                    task.hasExpiry,
                    task.expiresAtNanos,
                    task.kind
                );
                if (ensureGlobalEntryCapacity(ring, task.key, target, task.stats)) {
                    target.entries.add(new SlabEntry(task.key, slot));
                    publishTaskSlot(task, slot);
                } else {
                    drops.incrementAndGet();
                    recordDrop(task.stats, task.kind);
                }
            }
        } finally {
            for (int i = 0; i < count; i++) {
                releaseTaskResources(tasks.get(i));
            }
            tasks.clear();
            if (ring.coalesceBuffer != null) {
                ring.coalesceBuffer.clear();
            }
        }
    }

    private void writeDirectTask(SlabRing ring, WriteTask task) {
        int len = task.bytes.length;
        int crc = computeCrc32c(ByteBuffer.wrap(task.bytes));
        Slab target = ensureActiveSlab(ring, len, 1, task.stats);
        if (target == null) {
            drops.incrementAndGet();
            recordDrop(task.stats, task.kind);
            return;
        }
        long preWritePos = target.writePos;
        try {
            writeFully(target.channel, ByteBuffer.wrap(task.bytes), preWritePos);
        } catch (IOException e) {
            target.dirtyAfterFailure = true;
            corruptOrIoErrors.incrementAndGet();
            recordPressureEvent();
            logger.debug("disk cache direct write failed for key [{}]", task.key, e);
            return;
        }
        target.writePos = preWritePos + len;
        target.committedBytes = target.writePos;
        SlabSlot slot = new SlabSlot(target.id, preWritePos, len, crc, task.hasExpiry, task.expiresAtNanos, task.kind);
        if (ensureGlobalEntryCapacity(ring, task.key, target, task.stats)) {
            target.entries.add(new SlabEntry(task.key, slot));
            publishTaskSlot(task, slot);
        } else {
            drops.incrementAndGet();
            recordDrop(task.stats, task.kind);
        }
    }

    private void writeStreamingTask(SlabRing ring, WriteTask task) {
        ByteBuffer scratch = ring.streamingScratchBuffer;
        if (scratch == null) {
            drops.incrementAndGet();
            recordDrop(task.stats, task.kind);
            return;
        }
        int exactLen = task.encodedLength;
        // Skip before slab rotation so a duplicate ticketed write cannot evict the live slot
        // it duplicates; commitSlotUnderPublishLock remains the authoritative publish fence.
        if (task.ticket != 0L && hasLiveSlotWithTicketAtLeast(task.key, task.ticket)) {
            return;
        }
        Slab target = ensureActiveSlab(ring, exactLen, 1, task.stats);
        if (target == null) {
            drops.incrementAndGet();
            recordDrop(task.stats, task.kind);
            return;
        }
        long preWritePos = target.writePos;
        CountingBoundedSink sink = new CountingBoundedSink(target.channel, preWritePos, exactLen, scratch);
        final int crc;
        try {
            task.streamingProducer.write(sink);
            crc = sink.finishAndVerifyCrc();
        } catch (Throwable t) {
            if (sink.anyChannelWrite) {
                target.dirtyAfterFailure = true;
            }
            corruptOrIoErrors.incrementAndGet();
            recordPressureEvent();
            logger.debug("disk cache streaming write failed for key [{}]", task.key, t);
            return;
        }
        target.writePos = preWritePos + exactLen;
        target.committedBytes = target.writePos;
        SlabSlot slot = new SlabSlot(target.id, preWritePos, exactLen, crc, task.hasExpiry, task.expiresAtNanos, task.ticket, task.kind);
        if (ensureGlobalEntryCapacity(ring, task.key, target, task.stats)) {
            target.entries.add(new SlabEntry(task.key, slot));
            publishTaskSlot(task, slot);
        } else {
            drops.incrementAndGet();
            recordDrop(task.stats, task.kind);
        }
    }

    private void publishTaskSlot(WriteTask task, SlabSlot slot) {
        task.publishInvoked = true;
        if (task.publishAction == null) {
            commitSlotUnderPublishLock(task, slot);
            return;
        }
        try {
            task.publishAction.publish(() -> commitSlotUnderPublishLock(task, slot));
        } finally {
            synchronized (publishLock) {
                removePendingWriteLocked(task.pendingWrite);
            }
        }
    }

    private boolean commitSlotUnderPublishLock(WriteTask task, SlabSlot slot) {
        synchronized (publishLock) {
            removePendingWriteLocked(task.pendingWrite);
            if (closed.get() || task.pendingWrite.cancelled || task.epoch < requestedRetireEpoch.get()) {
                return false;
            }
            if (isExpired(slot)) {
                return false;
            }
            SlabSlot existing = index.get(task.key);
            if (existing != null && task.ticket != 0L) {
                if (existing.ticket > task.ticket || (existing.ticket == task.ticket && isExpired(existing) == false)) {
                    return false;
                }
            }
            if (index.size() >= maxEntries && existing == null) {
                drops.incrementAndGet();
                recordDrop(task.stats, task.kind);
                return false;
            }
            SlabSlot prev = index.put(task.key, slot);
            if (prev != null) {
                liveIndexedBytes.addAndGet((long) slot.length - prev.length);
            } else {
                liveIndexedBytes.addAndGet(slot.length);
                if (task.onCommittedInsert != null) {
                    task.onCommittedInsert.run();
                }
            }
            writes.incrementAndGet();
            recordWrite(task.stats, task.kind, slot.length);
            return true;
        }
    }

    private boolean ensureGlobalEntryCapacity(
        SlabRing preferredRing,
        Object incomingKey,
        Slab protectedSlab,
        @Nullable DiskCacheStatsCounters stats
    ) {
        if (index.size() < maxEntries || index.containsKey(incomingKey)) {
            return true;
        }
        while (index.size() >= maxEntries && index.containsKey(incomingKey) == false) {
            if (tryRetireOldestSoleOwner(preferredRing, protectedSlab, stats) == false) {
                recordPressureEvent();
                return false;
            }
        }
        return true;
    }

    private boolean tryRetireOldestSoleOwner(SlabRing ring, Slab protectedSlab, @Nullable DiskCacheStatsCounters stats) {
        Slab oldest = ring.slabOrder.peekFirst();
        if (oldest == null || oldest == protectedSlab || oldest.isSoleOwner() == false) {
            return false;
        }
        ring.slabOrder.removeFirst();
        evictSlab(ring, oldest);
        evictions.incrementAndGet();
        recordEviction(stats, ring.kind);
        return true;
    }

    @Nullable
    private Slab ensureActiveSlab(SlabRing ring, int bytesNeeded, int entriesNeeded, @Nullable DiskCacheStatsCounters stats) {
        Slab active = ring.activeSlab;
        boolean needRotate = active == null || active.dirtyAfterFailure;
        if (needRotate == false) {
            if (active.entries.size() + entriesNeeded > ring.maxSlabEntries) {
                compactDeadEntries(active);
                if (active.entries.size() + entriesNeeded > ring.maxSlabEntries) {
                    needRotate = true;
                }
            }
            if (needRotate == false) {
                long limit = ring.slabSizeBytes - ring.relocationReserveBytes;
                if (active.writePos == 0L && bytesNeeded <= ring.slabSizeBytes) {
                    limit = ring.slabSizeBytes;
                }
                if (bytesNeeded > limit - active.writePos) {
                    needRotate = true;
                }
            }
        }
        if (needRotate == false) {
            if (hasHeadroomForBytes(bytesNeeded, "active slab write") == false) {
                recordPressureEvent();
                return null;
            }
            return active;
        }
        if (ring.physicalSlabCount.get() >= ring.maxSlabs) {
            Slab oldest = ring.slabOrder.peekFirst();
            if (oldest == null || oldest.isSoleOwner() == false) {
                recordPressureEvent();
                return null;
            }
            if (ring.kind == Kind.METADATA
                && ring.maxSlabs >= 2
                && active != null
                && active.dirtyAfterFailure == false
                && active != oldest) {
                relocateHitEntries(ring, oldest, active);
            }
            ring.slabOrder.removeFirst();
            evictSlab(ring, oldest);
            evictions.incrementAndGet();
            recordEviction(stats, ring.kind);
            if (ring.physicalSlabCount.get() >= ring.maxSlabs) {
                recordPressureEvent();
                return null;
            }
        }
        if (hasHeadroomForBytes(ring.slabSizeBytes, "slab allocation") == false) {
            recordPressureEvent();
            return null;
        }
        try {
            return openNewSlab(ring);
        } catch (IOException e) {
            corruptOrIoErrors.incrementAndGet();
            recordPressureEvent();
            logger.warn(() -> "failed to open new disk cache slab in [" + cacheDir + "] for ring [" + ring.kind + "]", e);
            return null;
        }
    }

    private boolean hasHeadroomForBytes(long bytesNeeded, String reason) {
        if (diskSpaceProbe == null) {
            return true;
        }
        try {
            long total = diskSpaceProbe.totalBytes();
            long usable = diskSpaceProbe.usableBytes();
            long headroom = diskSpaceProbe.requiredHeadroomBytes(total);
            if (usable < headroom || usable - headroom < bytesNeeded) {
                logger.debug(
                    "skipping ES|QL disk cache {} of [{}] bytes: usable [{}], headroom [{}], total [{}]",
                    reason,
                    bytesNeeded,
                    usable,
                    headroom,
                    total
                );
                return false;
            }
            return true;
        } catch (IOException e) {
            logger.debug("failed to query disk headroom for ES|QL disk cache; skipping {}", reason, e);
            return false;
        }
    }

    /**
     * Second-chance relocation of verified-hit entries from {@code oldest} into {@code dest}
     * (capped at {@code <= slabSize / 4} bytes and respecting {@code maxSlabEntries} via compact
     * or stop). Publishes strictly via exact-slot {@code index.replace(k, oldSlot, newSlot)} AFTER
     * CRC32C verification so concurrent invalidations or replacements are never resurrected.
     */
    private void relocateHitEntries(SlabRing ring, Slab oldest, Slab dest) {
        long maxRelocateBytes = ring.slabSizeBytes / 4L;
        long relocatedBytes = 0L;
        boolean compactedDest = false;
        ByteBuffer scratch = null;

        for (SlabEntry entry : oldest.entries) {
            SlabSlot oldSlot = entry.slot;
            if (oldSlot.hit == false || isExpired(oldSlot)) {
                continue;
            }
            if (index.get(entry.key) != oldSlot) {
                continue;
            }
            if (relocatedBytes + oldSlot.length > maxRelocateBytes) {
                continue;
            }
            if (oldSlot.length > ring.slabSizeBytes - dest.writePos) {
                continue;
            }
            if (hasHeadroomForBytes(oldSlot.length, "second-chance relocation") == false) {
                recordPressureEvent();
                return;
            }
            if (dest.entries.size() >= ring.maxSlabEntries) {
                if (compactedDest == false) {
                    compactDeadEntries(dest);
                    compactedDest = true;
                }
                if (dest.entries.size() >= ring.maxSlabEntries) {
                    break;
                }
            }
            if (scratch == null || scratch.capacity() < oldSlot.length) {
                scratch = ByteBuffer.allocate(oldSlot.length);
            }
            scratch.clear().limit(oldSlot.length);
            try {
                int read = Channels.readFromFileChannel(oldest.channel, oldSlot.offset, scratch);
                if (read != oldSlot.length) {
                    corruptOrIoErrors.incrementAndGet();
                    continue;
                }
                scratch.flip();
                if (computeCrc32c(scratch.duplicate()) != oldSlot.crc32c) {
                    corruptOrIoErrors.incrementAndGet();
                    continue;
                }
                long preWritePos = dest.writePos;
                writeFully(dest.channel, scratch, preWritePos);
                dest.writePos = preWritePos + oldSlot.length;
                dest.committedBytes = dest.writePos;
                relocatedBytes += oldSlot.length;
                SlabSlot newSlot = new SlabSlot(
                    dest.id,
                    preWritePos,
                    oldSlot.length,
                    oldSlot.crc32c,
                    oldSlot.hasExpiry,
                    oldSlot.expiresAtNanos,
                    oldSlot.ticket,
                    oldSlot.kind
                );
                if (replaceSlotExact(entry.key, oldSlot, newSlot)) {
                    dest.entries.add(new SlabEntry(entry.key, newSlot));
                    relocations.incrementAndGet();
                }
            } catch (IOException e) {
                corruptOrIoErrors.incrementAndGet();
                recordPressureEvent();
                logger.debug("second-chance relocation failed for key [{}]", entry.key, e);
                return;
            }
        }
    }

    private void compactDeadEntries(Slab slab) {
        slab.entries.removeIf(entry -> index.get(entry.key) != entry.slot);
    }

    private Slab openNewSlab(SlabRing ring) throws IOException {
        int id = nextSlabId.getAndIncrement();
        Path path = cacheDir.resolve(ring.kind.fileName(id));
        FileChannel channel = channelFactory.open(path);
        ring.physicalSlabCount.incrementAndGet();
        Slab slab = new Slab(id, ring.kind, path, channel, ring.physicalSlabCount, slabDeleter);
        slabs.put(id, slab);
        ring.slabOrder.addLast(slab);
        ring.activeSlab = slab;
        return slab;
    }

    private void evictSlab(SlabRing ring, Slab slab) {
        for (SlabEntry entry : slab.entries) {
            removeSlotExact(entry.key, entry.slot);
        }
        slab.entries.clear();
        slabs.remove(slab.id);
        if (ring.activeSlab == slab) {
            ring.activeSlab = null;
        }
        slab.decRef();
    }

    private void retireAllSlabs(SlabRing ring) {
        while (ring.slabOrder.isEmpty() == false) {
            Slab slab = ring.slabOrder.removeFirst();
            evictSlab(ring, slab);
        }
        ring.activeSlab = null;
    }

    private void drainQueueAndReleaseAll() {
        WriteTask task;
        while ((task = writeQueue.poll()) != null) {
            releaseTaskResources(task);
        }
    }

    /**
     * Bounded single-owner shutdown: cancels in-flight/queued writes and clears {@link #index}
     * under {@link #publishLock}, stops reads, interrupts the writer thread, and waits up to
     * {@link #CLOSE_JOIN_MS}. If join times out on a slow OS syscall, logs {@code WARN} and
     * returns without touching writer-owned slabs or direct buffers (writer's {@code finally}
     * completes cleanup when its syscall returns).
     */
    @Override
    public void close() {
        synchronized (publishLock) {
            if (closed.compareAndSet(false, true) == false) {
                return;
            }
            requestedRetireEpoch.incrementAndGet();
            for (List<PendingWrite> list : activeWrites.values()) {
                for (PendingWrite pw : list) {
                    pw.cancelled = true;
                }
            }
            index.clear();
            liveIndexedBytes.set(0L);
        }
        writerThread.interrupt();
        readExecutor.shutdownNow();
        for (ReadTask readTask : new ArrayList<>(pendingReads)) {
            if (pendingReads.remove(readTask)) {
                try {
                    readTask.abort();
                } catch (Throwable t) {
                    logger.debug("failed to abort queued disk cache read task during close", t);
                }
            }
        }
        try {
            writerThread.join(CLOSE_JOIN_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            readExecutor.awaitTermination(CLOSE_JOIN_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (writerThread.isAlive()) {
            logger.warn(
                "ES|QL disk cache writer thread still alive after [{}]ms; leaving writer-owned cleanup to writer finally block",
                CLOSE_JOIN_MS
            );
        }
        inFlightFooters.forEach((key, future) -> future.completeExceptionally(new IOException("disk cache closed")));
        inFlightFooters.clear();
    }

    // === Telemetry & test inspection ===

    public BlockStats blockStats() {
        return new BlockStats(
            blockHits.get(),
            blockPartialHits.get(),
            blockMisses.get(),
            rangeFallbackHits.get(),
            rangeFallbackMisses.get(),
            alignExpandExtraBytes.get(),
            oversizedBypasses.get()
        );
    }

    public long blockHits() {
        return blockHits.get();
    }

    public long blockPartialHits() {
        return blockPartialHits.get();
    }

    public long blockMisses() {
        return blockMisses.get();
    }

    public long rangeFallbackHits() {
        return rangeFallbackHits.get();
    }

    public long rangeFallbackMisses() {
        return rangeFallbackMisses.get();
    }

    public long alignExpandExtraBytes() {
        return alignExpandExtraBytes.get();
    }

    public long oversizedBypasses() {
        return oversizedBypasses.get();
    }

    public long hits() {
        return hits.get();
    }

    public long misses() {
        return misses.get();
    }

    public long writes() {
        return writes.get();
    }

    public long drops() {
        return drops.get();
    }

    public long doorkeeperRejects() {
        return doorkeeperRejects.get();
    }

    public long evictions() {
        return evictions.get();
    }

    public long relocations() {
        return relocations.get();
    }

    public long corruptOrIoErrors() {
        return corruptOrIoErrors.get();
    }

    public long pendingWriteBytes() {
        return pendingWriteBytes.get();
    }

    public int pendingStreamingProducers() {
        synchronized (streamingBudgetLock) {
            return pendingStreamingProducers;
        }
    }

    public long pendingStreamingHeapBytes() {
        synchronized (streamingBudgetLock) {
            return pendingStreamingHeapBytes;
        }
    }

    public int slabCount() {
        return slabs.size();
    }

    public int physicalSlabCount() {
        return metaRing.physicalSlabCount.get() + (dataRing != null ? dataRing.physicalSlabCount.get() : 0);
    }

    public int physicalSlabCount(Kind kind) {
        SlabRing ring = ringFor(kind);
        return ring != null ? ring.physicalSlabCount.get() : 0;
    }

    public long metaSlabSizeBytes() {
        return metaRing.slabSizeBytes;
    }

    public long dataSlabSizeBytes() {
        return dataRing != null ? dataRing.slabSizeBytes : 0L;
    }

    public int maxEntries() {
        return maxEntries;
    }

    public int maxSlabEntries() {
        return metaRing.maxSlabEntries;
    }

    public int indexSize() {
        return index.size();
    }

    int activeWritesSizeForTests() {
        synchronized (publishLock) {
            int total = 0;
            for (List<PendingWrite> list : activeWrites.values()) {
                total += list.size();
            }
            return total;
        }
    }

    int activeSlabEntriesForTests(Kind kind) {
        SlabRing ring = ringFor(kind);
        return ring != null && ring.activeSlab != null ? ring.activeSlab.entries.size() : 0;
    }

    @Nullable
    RotatingBloomDoorkeeper doorkeeperForTests() {
        return doorkeeper;
    }

    void awaitPendingWritesForTests(long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while ((pendingWriteBytes.get() > 0 || pendingStreamingProducers() > 0) && System.nanoTime() < deadline) {
            Thread.sleep(5L);
        }
    }

    @Nullable
    Path slabPathForTests(int slabId) {
        Slab slab = slabs.get(slabId);
        return slab != null ? slab.path : null;
    }

    Thread writerThreadForTests() {
        return writerThread;
    }

    boolean isReadExecutorTerminatedForTests() {
        return readExecutor.isTerminated();
    }

    void setSlabDeleterForTests(SlabDeleter deleter) {
        this.slabDeleter = Objects.requireNonNull(deleter, "deleter must not be null");
    }

    int readThreadsForTests() {
        return readThreads;
    }

    void triggerPressureForTests() {
        recordPressureEvent();
    }

    int dataRingMaxSlabsForTests() {
        return dataRing != null ? dataRing.maxSlabs : 0;
    }

    void setBeforeFooterRecheckForTests(@Nullable Consumer<FooterByteCache.Key> hook) {
        this.beforeFooterRecheckForTests = hook;
    }
}
