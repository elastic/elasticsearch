/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.ResumeBypassingStorageObject;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Decorates a {@link StorageObject} to serve immutable, versioned async range reads from
 * {@link DiskSlabByteCache} using fixed file-offset-aligned blocks with a size-gated hybrid
 * fallback to exact {@link DiskSlabByteCache.RangeKey} entries for small misses
 * ({@code length < blockSize / 2}).
 *
 * <p><b>Fail-open bypass:</b> skips the cache when {@code version() == null}, the scheme is
 * {@code file}, {@code fileLength <= 0}, {@code length <= 0}, or {@code length > Integer.MAX_VALUE}.
 * Large reads exceeding {@link DiskSlabByteCache#maxEntryBytes()} are decomposed into fixed
 * blocks and cached cleanly.
 */
public final class CachingStorageObject implements StorageObject, ResumeBypassingStorageObject {

    private static final Logger logger = LogManager.getLogger(CachingStorageObject.class);

    private final StorageObject delegate;
    private final DiskSlabByteCache cache;
    @Nullable
    private final ThreadContext threadContext;
    private final DiskCacheStatsCounters diskCacheStats;
    private final int maxMissGetBytes;

    public CachingStorageObject(StorageObject delegate, DiskSlabByteCache cache) {
        this(delegate, cache, null);
    }

    public CachingStorageObject(StorageObject delegate, DiskSlabByteCache cache, @Nullable ThreadContext threadContext) {
        this(
            delegate,
            cache,
            threadContext,
            BlockReadPlanner.alignMaxMissGetBytes(ExternalSourceSettings.BLOB_STORE_GET_SIZE_BYTES, cache.blockSizeBytes()),
            new DiskCacheStatsCounters()
        );
    }

    CachingStorageObject(StorageObject delegate, DiskSlabByteCache cache, @Nullable ThreadContext threadContext, int maxMissGetBytes) {
        this(delegate, cache, threadContext, maxMissGetBytes, new DiskCacheStatsCounters());
    }

    private CachingStorageObject(
        StorageObject delegate,
        DiskSlabByteCache cache,
        @Nullable ThreadContext threadContext,
        int maxMissGetBytes,
        DiskCacheStatsCounters diskCacheStats
    ) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.cache = Objects.requireNonNull(cache, "cache must not be null");
        this.threadContext = threadContext;
        this.maxMissGetBytes = BlockReadPlanner.alignMaxMissGetBytes(maxMissGetBytes, cache.blockSizeBytes());
        this.diskCacheStats = diskCacheStats;
    }

    /** Returns a copy wrapping {@code wrapper.apply(delegate)} so inner decorators stay below this cache layer. */
    public CachingStorageObject wrappingDelegate(UnaryOperator<StorageObject> wrapper) {
        return new CachingStorageObject(wrapper.apply(delegate), cache, threadContext, maxMissGetBytes, diskCacheStats);
    }

    @Override
    public StorageIdentity storageIdentity() {
        return delegate.storageIdentity();
    }

    @Override
    public InputStream newStream() throws IOException {
        recordBypassStream(0L);
        return delegate.newStream();
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        recordBypassStream(length);
        return delegate.newStream(position, length);
    }

    @Override
    public long length() throws IOException {
        return delegate.length();
    }

    @Override
    public long knownLength() {
        return delegate.knownLength();
    }

    @Override
    public String contentGeneration() {
        return delegate.contentGeneration();
    }

    @Override
    @Nullable
    public String version() {
        return delegate.version();
    }

    @Override
    @Nullable
    public String probedVersion() {
        return delegate.probedVersion();
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return delegate.lengthForFooterCacheKey();
    }

    @Override
    public long offsetForFooterCache(long position) {
        return delegate.offsetForFooterCache(position);
    }

    @Override
    public Instant lastModified() throws IOException {
        return delegate.lastModified();
    }

    @Override
    public boolean exists() throws IOException {
        return delegate.exists();
    }

    @Override
    public StoragePath path() {
        return delegate.path();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public void abortStream(InputStream stream) throws IOException {
        delegate.abortStream(stream);
    }

    @Override
    public InputStream withoutResume(InputStream stream) {
        return ResumeBypassingStorageObject.withoutResume(delegate, stream);
    }

    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        recordBypassSync(target != null ? target.remaining() : 0L);
        return delegate.readBytes(position, target);
    }

    @Override
    public void readBytesAsync(long position, ByteBuffer target, Executor executor, ActionListener<Integer> listener) {
        recordBypassSync(target != null ? target.remaining() : 0L);
        delegate.readBytesAsync(position, target, executor, listener);
    }

    @Override
    public void readBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        startReadBytesAsync(position, length, factory, executor, listener, false);
    }

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener
    ) {
        return startReadBytesAsync(position, length, factory, executor, listener, false);
    }

    @Override
    public Releasable startReadBytesAsync(
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        if (cache.isDataRingEnabled() == false) {
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        FileContext ctx = tryResolveFileContext(position, length);
        if (ctx == null) {
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        // Only block-cache whole-file views; RangeStorageObject sub-views stay on the exact RangeKey path.
        if (ctx.viewStart != 0L || ctx.viewEnd != ctx.fileLength) {
            return handleRangeFallback(ctx, position, length, factory, executor, listener, barge);
        }
        int blockSize = cache.blockSizeBytes();
        long firstBlock = ctx.absOffset / blockSize;
        long lastBlock = (ctx.absOffset + ctx.length - 1L) / blockSize;
        int blockCount = Math.toIntExact(lastBlock - firstBlock + 1L);
        boolean[] blockPresent = new boolean[blockCount];
        for (int i = 0; i < blockCount; i++) {
            blockPresent[i] = cache.hasBlockEntry(ctx.blockKey(firstBlock + i));
        }

        BlockReadPlanner.Plan plan = BlockReadPlanner.plan(
            ctx.absOffset,
            ctx.length,
            ctx.fileLength,
            blockSize,
            maxMissGetBytes,
            blockPresent
        );

        return switch (plan.mode()) {
            case RANGE_FALLBACK -> handleRangeFallback(ctx, position, length, factory, executor, listener, barge);
            case FULL_HIT -> serveFullBlockHit(ctx, plan, factory, executor, listener, barge);
            case ALIGN_EXPAND_MISS -> serveAlignExpandMiss(ctx, plan, factory, executor, listener, barge);
            case PARTIAL_HIT -> servePartialBlockHit(ctx, plan, factory, executor, listener, barge);
        };
    }

    private Releasable handleRangeFallback(
        FileContext ctx,
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        if (ctx.length > cache.maxEntryBytes()) {
            cache.recordOversizedBypass(ctx.length, diskCacheStats);
            return delegate.startReadBytesAsync(position, length, factory, executor, listener, barge);
        }
        DiskSlabByteCache.RangeKey key = ctx.rangeKey();
        if (cache.hasEntry(key)) {
            cache.recordRangeFallbackHit();
            return serveFromCache(key, position, length, factory, executor, listener, barge);
        }
        cache.recordRangeFallbackMiss(diskCacheStats);
        ActionListener<DirectReadBuffer> writeBackListener = new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                try {
                    ByteBuffer bb = buf.buffer();
                    int remaining = bb.remaining();
                    diskCacheStats.recordDataBytesFromSource(remaining);
                    cache.recordDataBytesFromSource(remaining);
                    if (remaining == key.length()) {
                        cache.offerAsync(key, bb, diskCacheStats);
                    }
                } catch (RuntimeException e) {
                    logger.debug("disk cache offerAsync failed for key [{}]", key, e);
                }
                listener.onResponse(buf);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
        return delegate.startReadBytesAsync(position, length, factory, executor, writeBackListener, barge);
    }

    private Releasable serveAlignExpandMiss(
        FileContext ctx,
        BlockReadPlanner.Plan plan,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        cache.recordBlockMiss(plan.alignExpandExtraBytes(), diskCacheStats);
        // Zero-copy fast path for a single exact-fit aligned miss run.
        if (plan.missRuns().size() == 1) {
            BlockReadPlanner.MissRun run = plan.missRuns().get(0);
            if (run.fetchAbsOffset() == ctx.absOffset && run.fetchLength() == ctx.length) {
                ActionListener<DirectReadBuffer> writeBackListener = new ActionListener<>() {
                    @Override
                    public void onResponse(DirectReadBuffer buf) {
                        ByteBuffer bb = buf.buffer();
                        int remaining = bb.remaining();
                        try {
                            diskCacheStats.recordDataBytesFromSource(remaining);
                            cache.recordDataBytesFromSource(remaining);
                        } catch (RuntimeException ignored) {
                            // Best-effort telemetry must never break the response callback.
                        }
                        if (remaining != run.fetchLength()) {
                            try {
                                buf.close();
                            } finally {
                                listener.onFailure(
                                    new IOException(
                                        "short read from backing storage: expected ["
                                            + run.fetchLength()
                                            + "] bytes, got ["
                                            + remaining
                                            + "]"
                                    )
                                );
                            }
                            return;
                        }
                        try {
                            offerRunBlocks(ctx, run, bb);
                        } catch (RuntimeException e) {
                            logger.debug("disk cache offerBlockAsync failed for [{}]", ctx.canonicalUri, e);
                        }
                        listener.onResponse(buf);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        listener.onFailure(e);
                    }
                };
                return delegate.startReadBytesAsync(
                    run.fetchAbsOffset() - ctx.viewStart,
                    run.fetchLength(),
                    factory,
                    executor,
                    writeBackListener,
                    barge
                );
            }
        }
        return executeScatterGather(ctx, List.of(), plan.missRuns(), factory, executor, listener, barge, true);
    }

    private Releasable servePartialBlockHit(
        FileContext ctx,
        BlockReadPlanner.Plan plan,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        cache.recordBlockPartialHit(plan.alignExpandExtraBytes());
        return executeScatterGather(ctx, plan.hitBlocks(), plan.missRuns(), factory, executor, listener, barge, false);
    }

    private Releasable serveFullBlockHit(
        FileContext ctx,
        BlockReadPlanner.Plan plan,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        cache.recordBlockHit();
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean startedOrAborted = new AtomicBoolean();
        AtomicReference<Releasable> fallbackHandle = new AtomicReference<>(() -> {});
        Supplier<ThreadContext.StoredContext> storedContext = threadContext == null ? null : threadContext.newRestorableContext(false);
        StorageRetryCancellation.ContextSnapshot callerContext = StorageRetryCancellation.captureContext();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();
        DiskSlabByteCache.ReadTask task = new DiskSlabByteCache.ReadTask() {
            @Override
            public void run() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                        return;
                    }
                    final DirectReadBuffer target;
                    try {
                        target = factory.allocateWritableWindow(ctx.length);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    ByteBuffer targetBase = target.buffer().duplicate();
                    List<BlockReadPlanner.HitBlock> missed = null;
                    boolean drbClosed = false;
                    try {
                        for (BlockReadPlanner.HitBlock hb : plan.hitBlocks()) {
                            if (cancelled.get()) {
                                target.close();
                                drbClosed = true;
                                listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                                return;
                            }
                            DiskSlabByteCache.ReadLease lease = cache.tryAcquireRead(ctx.blockKey(hb.blockIndex()), diskCacheStats);
                            if (lease == null) {
                                if (missed == null) {
                                    missed = new ArrayList<>();
                                }
                                missed.add(hb);
                                continue;
                            }
                            boolean ok = false;
                            try {
                                ByteBuffer dst = targetBase.duplicate();
                                dst.position(hb.targetOffset()).limit(hb.targetOffset() + hb.sliceLength());
                                ok = cache.readSliceInto(lease, hb.sliceOffset(), hb.sliceLength(), dst, factory, diskCacheStats, false);
                            } catch (Exception e) {
                                logger.debug(
                                    "disk cache readSliceInto threw for [{}#{}]; failing open",
                                    ctx.canonicalUri,
                                    hb.blockIndex(),
                                    e
                                );
                            } finally {
                                lease.close();
                            }
                            if (ok == false) {
                                if (missed == null) {
                                    missed = new ArrayList<>();
                                }
                                missed.add(hb);
                            }
                        }
                    } catch (Error err) {
                        if (drbClosed == false) {
                            try {
                                target.close();
                            } catch (Throwable closeEx) {
                                if (closeEx != err) {
                                    err.addSuppressed(closeEx);
                                }
                            }
                        }
                        throw err;
                    }
                    if (missed == null) {
                        boolean handedOff = false;
                        try {
                            target.buffer().position(0).limit(ctx.length);
                            listener.onResponse(target);
                            handedOff = true;
                        } catch (Exception e) {
                            if (handedOff == false) {
                                try {
                                    target.close();
                                } catch (Exception closeEx) {
                                    if (closeEx != e) {
                                        e.addSuppressed(closeEx);
                                    }
                                }
                            }
                            throw e;
                        }
                        return;
                    }
                    // At least one block was evicted or failed CRC: fall back only the missing blocks into target.
                    ScatterGatherState state = new ScatterGatherState(
                        ctx,
                        target,
                        targetBase,
                        factory,
                        executor,
                        listener,
                        barge,
                        storedContext,
                        callerContext,
                        callerObserver,
                        false
                    );
                    if (cancelled.get()) {
                        state.cancel();
                        state.releaseDispatchRef();
                        return;
                    }
                    fallbackHandle.set(state::cancel);
                    try {
                        for (BlockReadPlanner.HitBlock hb : missed) {
                            state.startBlockFallback(hb);
                        }
                    } finally {
                        state.releaseDispatchRef();
                    }
                    if (cancelled.get()) {
                        state.cancel();
                    }
                });
            }

            @Override
            public void abort() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                    } else {
                        listener.onFailure(new IOException("disk cache closed"));
                    }
                });
            }
        };
        try {
            cache.submitRead(task);
        } catch (RejectedExecutionException rejected) {
            cache.recordBlockMiss(0L, diskCacheStats);
            return delegate.startReadBytesAsync(
                ctx.absOffset - ctx.viewStart,
                ctx.length,
                factory,
                executor,
                bytesFromSourceListener(listener),
                barge
            );
        }
        return () -> {
            cancelled.set(true);
            fallbackHandle.get().close();
        };
    }

    private Releasable executeScatterGather(
        FileContext ctx,
        List<BlockReadPlanner.HitBlock> hitBlocks,
        List<BlockReadPlanner.MissRun> missRuns,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge,
        boolean missAlreadyRecorded
    ) {
        final DirectReadBuffer target;
        try {
            target = factory.allocateWritableWindow(ctx.length);
        } catch (Exception e) {
            listener.onFailure(e);
            return () -> {};
        }
        ByteBuffer targetBase = target.buffer().duplicate();
        Supplier<ThreadContext.StoredContext> storedContext = threadContext == null ? null : threadContext.newRestorableContext(false);
        StorageRetryCancellation.ContextSnapshot callerContext = StorageRetryCancellation.captureContext();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();

        ScatterGatherState state = new ScatterGatherState(
            ctx,
            target,
            targetBase,
            factory,
            executor,
            listener,
            barge,
            storedContext,
            callerContext,
            callerObserver,
            missAlreadyRecorded
        );
        try {
            if (hitBlocks.isEmpty() == false) {
                state.submitHitBlocks(hitBlocks);
            }
            for (BlockReadPlanner.MissRun run : missRuns) {
                if (state.isAborted()) {
                    break;
                }
                state.startMissRun(run);
            }
        } finally {
            state.releaseDispatchRef();
        }
        return state::cancel;
    }

    private final class ScatterGatherState {
        private final FileContext ctx;
        private final DirectReadBuffer target;
        private final ByteBuffer targetBase;
        private final DirectBufferFactory factory;
        private final Executor executor;
        private final ActionListener<DirectReadBuffer> listener;
        private final boolean barge;
        @Nullable
        private final Supplier<ThreadContext.StoredContext> storedContext;
        private final StorageRetryCancellation.ContextSnapshot callerContext;
        @Nullable
        private final CacheInsertionObserver callerObserver;

        // targetRefs starts at 1 for the dispatch owner; target.close() runs strictly when it reaches 0 and handedOff is false.
        private final AtomicInteger targetRefs = new AtomicInteger(1);
        // remainingOps starts at 1 for the dispatch owner so completion cannot fire until every op is registered.
        private final AtomicInteger remainingOps = new AtomicInteger(1);
        private final AtomicBoolean completed = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean handedOff = new AtomicBoolean();
        // Counting unit: at most one miss per read request that dispatches any backing-storage GET
        // (cold align-expand, partial hit, evicted lease, corrupt slot, or IO error fallback).
        private final AtomicBoolean missRecorded;
        private final List<Releasable> handles = new ArrayList<>();

        private ScatterGatherState(
            FileContext ctx,
            DirectReadBuffer target,
            ByteBuffer targetBase,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener,
            boolean barge,
            @Nullable Supplier<ThreadContext.StoredContext> storedContext,
            StorageRetryCancellation.ContextSnapshot callerContext,
            @Nullable CacheInsertionObserver callerObserver,
            boolean missAlreadyRecorded
        ) {
            this.ctx = ctx;
            this.target = target;
            this.targetBase = targetBase;
            this.factory = factory;
            this.executor = executor;
            this.listener = listener;
            this.barge = barge;
            this.storedContext = storedContext;
            this.callerContext = callerContext;
            this.callerObserver = callerObserver;
            this.missRecorded = new AtomicBoolean(missAlreadyRecorded);
        }

        private void recordFallbackMissOnce() {
            if (missRecorded.compareAndSet(false, true)) {
                cache.recordDataFallbackMiss(diskCacheStats);
            }
        }

        private boolean isAborted() {
            return cancelled.get() || completed.get();
        }

        private void registerHandle(Releasable handle) {
            boolean cancelNow = false;
            synchronized (handles) {
                if (isAborted()) {
                    cancelNow = true;
                } else {
                    handles.add(handle);
                }
            }
            if (cancelNow) {
                closeQuietly(handle);
            }
        }

        private void cancelHandles() {
            List<Releasable> toClose;
            synchronized (handles) {
                if (handles.isEmpty()) {
                    return;
                }
                toClose = new ArrayList<>(handles);
                handles.clear();
            }
            for (Releasable handle : toClose) {
                closeQuietly(handle);
            }
        }

        private void cancel() {
            cancelled.set(true);
            boolean shouldFail = completed.compareAndSet(false, true);
            cancelHandles();
            if (shouldFail) {
                listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
            }
        }

        private void beginOp() {
            targetRefs.incrementAndGet();
            remainingOps.incrementAndGet();
        }

        private void releaseTargetRef() {
            if (targetRefs.decrementAndGet() == 0 && handedOff.get() == false) {
                target.close();
            }
        }

        private boolean tryRetainTargetRef() {
            while (true) {
                int current = targetRefs.get();
                if (current <= 0) {
                    return false;
                }
                if (targetRefs.compareAndSet(current, current + 1)) {
                    return true;
                }
            }
        }

        private void completeOp(@Nullable Exception failure) {
            boolean shouldFail = false;
            if (failure != null) {
                shouldFail = completed.compareAndSet(false, true);
                cancelled.set(true);
                cancelHandles();
            }
            boolean decremented = false;
            try {
                if (shouldFail) {
                    listener.onFailure(failure);
                }
                int remaining = remainingOps.decrementAndGet();
                decremented = true;
                boolean shouldDeliver = failure == null
                    && remaining == 0
                    && cancelled.get() == false
                    && completed.compareAndSet(false, true);
                if (shouldDeliver) {
                    target.buffer().position(0).limit(ctx.length);
                    listener.onResponse(target);
                    handedOff.set(true);
                }
            } finally {
                if (decremented == false) {
                    remainingOps.decrementAndGet();
                }
                releaseTargetRef();
            }
        }

        private void releaseDispatchRef() {
            completeOp(null);
        }

        private void submitHitBlocks(List<BlockReadPlanner.HitBlock> hitBlocks) {
            beginOp();
            AtomicBoolean startedOrAborted = new AtomicBoolean();
            DiskSlabByteCache.ReadTask task = new DiskSlabByteCache.ReadTask() {
                @Override
                public void run() {
                    if (startedOrAborted.compareAndSet(false, true) == false) {
                        return;
                    }
                    runUnder(storedContext, callerContext, callerObserver, () -> {
                        Exception failure = null;
                        try {
                            for (BlockReadPlanner.HitBlock hb : hitBlocks) {
                                if (isAborted()) {
                                    break;
                                }
                                DiskSlabByteCache.ReadLease lease = cache.tryAcquireRead(ctx.blockKey(hb.blockIndex()), diskCacheStats);
                                if (lease == null) {
                                    startBlockFallback(hb);
                                    continue;
                                }
                                boolean ok = false;
                                try {
                                    ByteBuffer dst = targetBase.duplicate();
                                    dst.position(hb.targetOffset()).limit(hb.targetOffset() + hb.sliceLength());
                                    ok = cache.readSliceInto(
                                        lease,
                                        hb.sliceOffset(),
                                        hb.sliceLength(),
                                        dst,
                                        factory,
                                        diskCacheStats,
                                        false
                                    );
                                } catch (Exception e) {
                                    logger.debug(
                                        "disk cache readSliceInto threw for [{}#{}]; falling back",
                                        ctx.canonicalUri,
                                        hb.blockIndex(),
                                        e
                                    );
                                } finally {
                                    lease.close();
                                }
                                if (ok == false && isAborted() == false) {
                                    startBlockFallback(hb);
                                }
                            }
                        } catch (Exception e) {
                            failure = e;
                        } catch (Error err) {
                            failure = new RuntimeException(err);
                            throw err;
                        } finally {
                            completeOp(failure);
                        }
                    });
                }

                @Override
                public void abort() {
                    if (startedOrAborted.compareAndSet(false, true) == false) {
                        return;
                    }
                    runUnder(
                        storedContext,
                        callerContext,
                        callerObserver,
                        () -> completeOp(
                            cancelled.get() ? new TaskCancelledException("disk cache read cancelled") : new IOException("disk cache closed")
                        )
                    );
                }
            };
            try {
                cache.submitRead(task);
            } catch (RejectedExecutionException rejected) {
                try {
                    for (BlockReadPlanner.HitBlock hb : hitBlocks) {
                        if (isAborted()) {
                            break;
                        }
                        startBlockFallback(hb);
                    }
                } finally {
                    completeOp(null);
                }
            }
        }

        private void startBlockFallback(BlockReadPlanner.HitBlock hb) {
            boolean expand = hb.sliceLength() == hb.expectedBlockLength() || hb.sliceLength() >= cache.blockSizeBytes() / 2;
            long sliceAbsStart = hb.blockFileOffset() + hb.sliceOffset();
            long alignedEnd = Math.min(ctx.fileLength, hb.blockFileOffset() + hb.expectedBlockLength());
            long fetchStart = expand ? hb.blockFileOffset() : sliceAbsStart;
            long fetchEnd = expand ? alignedEnd : sliceAbsStart + hb.sliceLength();
            int fetchLen = Math.toIntExact(fetchEnd - fetchStart);
            int overlapOffset = Math.toIntExact(sliceAbsStart - fetchStart);
            List<BlockReadPlanner.BlockSlice> toCache = expand
                ? List.of(new BlockReadPlanner.BlockSlice(hb.blockIndex(), 0, hb.expectedBlockLength()))
                : List.of();
            BlockReadPlanner.MissRun run = new BlockReadPlanner.MissRun(
                fetchStart,
                fetchLen,
                overlapOffset,
                hb.targetOffset(),
                hb.sliceLength(),
                toCache
            );
            startMissRun(run);
        }

        private DirectBufferFactory missBufferFactory(BlockReadPlanner.MissRun run) {
            // Read interior miss runs directly into disjoint slices of a heap target (zero extra allocation or copy).
            // Skip for direct buffers because DirectReadBuffer.close() may poison direct memory under debug tracking.
            // Non-interior (edge) runs cannot fit their block-aligned overhang into target, so they stay coalesced
            // on the caller's breaker-tracked factory (bounded by at most two edge runs <= 2 * maxMissGetBytes) to
            // avoid splitting one edge GET into extra object-store round-trips; breaker trips fail safely via IOException.
            if (run.isInterior() == false || targetBase.isDirect() || targetBase.hasArray() == false) {
                return factory;
            }
            return requestedLen -> {
                if (requestedLen == run.fetchLength() && isAborted() == false && tryRetainTargetRef()) {
                    ByteBuffer slice = targetBase.duplicate();
                    slice.position(run.targetOffset()).limit(run.targetOffset() + run.fetchLength());
                    return new DirectReadBuffer(slice.slice(), this::releaseTargetRef);
                }
                return factory.allocate(requestedLen);
            };
        }

        private void startMissRun(BlockReadPlanner.MissRun run) {
            beginOp();
            recordFallbackMissOnce();
            DirectBufferFactory runFactory = missBufferFactory(run);
            AtomicBoolean finished = new AtomicBoolean();
            ActionListener<DirectReadBuffer> missListener = new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer missBuf) {
                    if (finished.compareAndSet(false, true) == false) {
                        missBuf.close();
                        return;
                    }
                    Exception failure = null;
                    try {
                        ByteBuffer bb = missBuf.buffer();
                        int remaining = bb.remaining();
                        try {
                            diskCacheStats.recordDataBytesFromSource(remaining);
                            cache.recordDataBytesFromSource(remaining);
                        } catch (RuntimeException ignored) {
                            // Best-effort telemetry must never break the response callback.
                        }
                        if (remaining != run.fetchLength()) {
                            failure = new IOException(
                                "short read from backing storage: expected [" + run.fetchLength() + "] bytes, got [" + remaining + "]"
                            );
                        } else if (isAborted() == false) {
                            boolean backedByTarget = run.isInterior()
                                && bb.hasArray()
                                && targetBase.hasArray()
                                && bb.array() == targetBase.array();
                            if (backedByTarget == false) {
                                int startPos = bb.position();
                                ByteBuffer src = bb.duplicate();
                                src.position(startPos + run.bufferOverlapOffset())
                                    .limit(startPos + run.bufferOverlapOffset() + run.overlapLength());
                                ByteBuffer dst = targetBase.duplicate();
                                dst.position(run.targetOffset()).limit(run.targetOffset() + run.overlapLength());
                                dst.put(src);
                            }
                            try {
                                offerRunBlocks(ctx, run, bb);
                            } catch (RuntimeException e) {
                                logger.debug("disk cache offerBlockAsync failed for [{}]", ctx.canonicalUri, e);
                            }
                        }
                    } catch (Exception e) {
                        failure = e;
                    } catch (Error err) {
                        failure = new RuntimeException(err);
                        throw err;
                    } finally {
                        try {
                            missBuf.close();
                        } finally {
                            completeOp(failure);
                        }
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    if (finished.compareAndSet(false, true) == false) {
                        return;
                    }
                    completeOp(e);
                }
            };
            try {
                Releasable handle = delegate.startReadBytesAsync(
                    run.fetchAbsOffset() - ctx.viewStart,
                    run.fetchLength(),
                    runFactory,
                    executor,
                    missListener,
                    barge
                );
                registerHandle(handle);
            } catch (Exception e) {
                if (finished.compareAndSet(false, true)) {
                    completeOp(e);
                }
            } catch (Error err) {
                if (finished.compareAndSet(false, true)) {
                    completeOp(new RuntimeException(err));
                }
                throw err;
            }
        }
    }

    private void offerRunBlocks(FileContext ctx, BlockReadPlanner.MissRun run, ByteBuffer missBuffer) {
        int basePos = missBuffer.position();
        for (BlockReadPlanner.BlockSlice bs : run.blocksToCache()) {
            ByteBuffer slice = missBuffer.duplicate();
            slice.position(basePos + bs.bufferOffset()).limit(basePos + bs.bufferOffset() + bs.length());
            cache.offerBlockAsync(ctx.blockKey(bs.blockIndex()), slice, diskCacheStats);
        }
    }

    private static void closeQuietly(Releasable releasable) {
        try {
            releasable.close();
        } catch (Exception e) {
            logger.debug("failed to cancel in-flight disk cache fallback read", e);
        }
    }

    private Releasable serveFromCache(
        DiskSlabByteCache.RangeKey key,
        long position,
        long length,
        DirectBufferFactory factory,
        Executor executor,
        ActionListener<DirectReadBuffer> listener,
        boolean barge
    ) {
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean startedOrAborted = new AtomicBoolean();
        AtomicReference<Releasable> fallbackHandle = new AtomicReference<>(() -> {});
        Supplier<ThreadContext.StoredContext> storedContext = threadContext == null ? null : threadContext.newRestorableContext(false);
        StorageRetryCancellation.ContextSnapshot callerContext = StorageRetryCancellation.captureContext();
        CacheInsertionObserver callerObserver = CacheInsertionObserver.current();
        DiskSlabByteCache.ReadTask task = new DiskSlabByteCache.ReadTask() {
            @Override
            public void run() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                        return;
                    }
                    DiskSlabByteCache.ReadLease lease = cache.tryAcquireRead(key, diskCacheStats);
                    if (lease == null) {
                        startFallback();
                        return;
                    }
                    final DirectReadBuffer drb;
                    try {
                        drb = factory.allocateWritableWindow(key.length());
                    } catch (Exception e) {
                        lease.close();
                        listener.onFailure(e);
                        return;
                    } catch (Error err) {
                        lease.close();
                        throw err;
                    }
                    boolean ok = false;
                    boolean drbClosed = false;
                    boolean readThrew = false;
                    try {
                        ok = cache.readInto(lease, drb.buffer(), diskCacheStats);
                    } catch (Exception e) {
                        readThrew = true;
                        logger.debug("disk cache readInto threw for key [{}]; failing open", key, e);
                    } catch (Error err) {
                        try {
                            drb.close();
                            drbClosed = true;
                        } catch (Throwable closeEx) {
                            if (closeEx != err) {
                                err.addSuppressed(closeEx);
                            }
                        }
                        throw err;
                    } finally {
                        lease.close();
                    }
                    if (ok == false) {
                        if (drbClosed == false) {
                            drb.close();
                        }
                        if (cancelled.get()) {
                            listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                            return;
                        }
                        if (readThrew) {
                            cache.recordDataFallbackMiss(diskCacheStats);
                        }
                        startFallback();
                        return;
                    }
                    boolean handedOff = false;
                    try {
                        drb.buffer().position(0).limit(key.length());
                        listener.onResponse(drb);
                        handedOff = true;
                    } catch (Exception e) {
                        if (handedOff == false) {
                            try {
                                drb.close();
                            } catch (Exception closeEx) {
                                if (closeEx != e) {
                                    e.addSuppressed(closeEx);
                                }
                            }
                        }
                        throw e;
                    }
                });
            }

            @Override
            public void abort() {
                if (startedOrAborted.compareAndSet(false, true) == false) {
                    return;
                }
                runUnder(storedContext, callerContext, callerObserver, () -> {
                    if (cancelled.get()) {
                        listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                    } else {
                        listener.onFailure(new IOException("disk cache closed"));
                    }
                });
            }

            private void startFallback() {
                if (cancelled.get()) {
                    listener.onFailure(new TaskCancelledException("disk cache read cancelled"));
                    return;
                }
                try {
                    Releasable fallback = delegate.startReadBytesAsync(
                        position,
                        length,
                        factory,
                        executor,
                        bytesFromSourceListener(listener),
                        barge
                    );
                    fallbackHandle.set(fallback);
                    if (cancelled.get()) {
                        fallback.close();
                    }
                } catch (Exception e) {
                    listener.onFailure(e);
                } catch (Error err) {
                    listener.onFailure(new RuntimeException(err));
                    throw err;
                }
            }
        };
        try {
            cache.submitRead(task);
        } catch (RejectedExecutionException rejected) {
            cache.recordMiss();
            diskCacheStats.recordDataMiss();
            return delegate.startReadBytesAsync(position, length, factory, executor, bytesFromSourceListener(listener), barge);
        }
        return () -> {
            cancelled.set(true);
            fallbackHandle.get().close();
        };
    }

    private ActionListener<DirectReadBuffer> bytesFromSourceListener(ActionListener<DirectReadBuffer> listener) {
        return new ActionListener<>() {
            @Override
            public void onResponse(DirectReadBuffer buf) {
                try {
                    int remaining = buf.buffer().remaining();
                    diskCacheStats.recordDataBytesFromSource(remaining);
                    cache.recordDataBytesFromSource(remaining);
                } catch (RuntimeException ignored) {
                    // Best-effort telemetry must never break the response callback.
                }
                listener.onResponse(buf);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        };
    }

    private static void runUnder(
        @Nullable Supplier<ThreadContext.StoredContext> storedContext,
        StorageRetryCancellation.ContextSnapshot callerContext,
        @Nullable CacheInsertionObserver callerObserver,
        Runnable action
    ) {
        if (storedContext == null) {
            try (Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)) {
                callerContext.run(action);
            }
            return;
        }
        try (
            ThreadContext.StoredContext ignored = storedContext.get();
            Releasable ignoredObserver = CacheInsertionObserver.activate(callerObserver)
        ) {
            callerContext.run(action);
        }
    }

    private void recordBypassStream(long bytes) {
        diskCacheStats.recordDataBypassStream();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_STREAM, bytes);
    }

    private void recordBypassSync(long bytes) {
        diskCacheStats.recordDataBypassSync();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_SYNC, bytes);
    }

    private void recordBypassOversized(long length) {
        diskCacheStats.recordDataBypassOversized(length);
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_OVERSIZED, length);
    }

    private void recordBypassOther(long bytes) {
        diskCacheStats.recordDataBypassOther();
        cache.recordDataBypass(ExternalSourceMetrics.CACHE_BYPASS_OTHER, bytes);
    }

    private record FileContext(
        StorageIdentity identity,
        String canonicalUri,
        String version,
        long fileLength,
        long absOffset,
        int length,
        long viewStart,
        long viewEnd
    ) {
        DiskSlabByteCache.BlockKey blockKey(long blockIndex) {
            return new DiskSlabByteCache.BlockKey(identity, canonicalUri, version, fileLength, blockIndex);
        }

        DiskSlabByteCache.RangeKey rangeKey() {
            return new DiskSlabByteCache.RangeKey(identity, canonicalUri, version, fileLength, absOffset, length);
        }
    }

    @Nullable
    private FileContext tryResolveFileContext(long position, long length) {
        if (position < 0 || length <= 0) {
            recordBypassOther(0L);
            return null;
        }
        if (length > Integer.MAX_VALUE) {
            if (length > cache.maxEntryBytes()) {
                recordBypassOversized(length);
            } else {
                recordBypassOther(length);
            }
            return null;
        }
        StoragePath path = delegate.path();
        if (path == null || "file".equalsIgnoreCase(path.scheme())) {
            recordBypassOther(length);
            return null;
        }
        String version = delegate.version();
        if (version == null) {
            recordBypassOther(length);
            return null;
        }
        StorageIdentity identity = delegate.storageIdentity();
        if (identity == null) {
            recordBypassOther(length);
            return null;
        }
        long knownLen = delegate.knownLength();
        if (knownLen <= 0) {
            recordBypassOther(length);
            return null;
        }
        final long fileLength;
        try {
            fileLength = delegate.lengthForFooterCacheKey();
        } catch (IOException e) {
            recordBypassOther(length);
            return null;
        }
        if (fileLength <= 0) {
            recordBypassOther(length);
            return null;
        }
        final long absOffset;
        try {
            absOffset = delegate.offsetForFooterCache(position);
        } catch (ArithmeticException e) {
            recordBypassOther(length);
            return null;
        }
        if (absOffset < 0) {
            recordBypassOther(length);
            return null;
        }
        long reqEnd;
        try {
            reqEnd = Math.addExact(absOffset, length);
        } catch (ArithmeticException e) {
            recordBypassOther(length);
            return null;
        }
        if (reqEnd > fileLength) {
            recordBypassOther(length);
            return null;
        }
        long viewStart = absOffset - position;
        if (viewStart < 0) {
            recordBypassOther(length);
            return null;
        }
        long viewEnd;
        try {
            viewEnd = Math.min(fileLength, Math.addExact(viewStart, knownLen));
        } catch (ArithmeticException e) {
            viewEnd = fileLength;
        }
        if (absOffset < viewStart || reqEnd > viewEnd) {
            recordBypassOther(length);
            return null;
        }
        return new FileContext(identity, path.toString(), version, fileLength, absOffset, (int) length, viewStart, viewEnd);
    }

    @Override
    public boolean supportsNativeAsync() {
        return delegate.supportsNativeAsync();
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return delegate.readBytesAsyncReleasesExecutor();
    }

    @Override
    public StorageObjectMetrics metrics() {
        return delegate.metrics();
    }

    @Override
    public DiskCacheStats diskCacheStats() {
        DiskCacheStats own = diskCacheStats.snapshot();
        DiskCacheStats inner = delegate.diskCacheStats();
        return inner.isZero() ? own : own.add(inner);
    }

    @Override
    public boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
        diskCacheStats.attachSink(target);
        delegate.attachDiskCacheStats(target);
        return true;
    }

    @Override
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        delegate.attachMetrics(metrics, scheme);
    }

    @Override
    public void bindRowGroup(RowGroupIo io) {
        delegate.bindRowGroup(io);
    }

    @Override
    public long admissionWaitTimeoutMs() {
        return delegate.admissionWaitTimeoutMs();
    }
}
