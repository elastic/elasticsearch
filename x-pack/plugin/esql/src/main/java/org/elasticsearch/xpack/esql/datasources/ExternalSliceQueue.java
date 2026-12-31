/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Thread-safe queue of {@link ExternalSplit} instances for parallel external source execution.
 * Analogous to {@code LuceneSliceQueue} but simpler: splits are claimed sequentially
 * via {@link #nextSplit()} until exhausted.
 * <p>
 * Data nodes use the lock-free array constructor. A coordinator paged listing uses
 * {@link #ExternalSliceQueue(List, ListingContinuation)}: a lock-guarded deque plus
 * single-flight {@link #refill(BooleanSupplier)} that appends the next LIST page.
 * After a refill of a non-final page, at most one {@link #setPrefetch prefetch} LIST+filter
 * of the next page runs in a slot distinct from waiter {@code inFlight}. The prefetched
 * page is planned only when a later refill consumes it. Reducing scans set {@code lowWater}
 * to driver count: {@link #nextSplit()} starts that plan when pending drops to the
 * watermark, without a waiter. Prefetch still LISTs so the watermark does not wait on
 * the round-trip. LIMIT keeps {@code lowWater = 0} and the same prefetch overlap.
 * <p>
 * On the live single-prefix paged path, for FIFO queues when {@code lowWater <= splitsPerPage}
 * (such as {@code LIMIT} with {@code lowWater = 0} or standard 1,000-file pages), the queue holds
 * {@code <= 3} pages (at most 2 planned pages plus 1 unplanned prefetch), bounding reservation to
 * {@code <= 2 * (pageListedEntries * 700 + Phase2Reservation(pageKeptFiles)) + 1 * (pageListedEntries * 700)},
 * where {@code pageListedEntries} counts raw listing entries (including retained partition/folder
 * rejects reserved by {@code filterListingEntries}) and {@code pageKeptFiles} counts kept files
 * passed to {@code Phase2Reservation}. Warm-cache single-prefix scans
 * ({@code FileSplitProvider.openWarmPageOne} / {@code CachedListingPager}) also
 * retain the cached listing snapshot reservation until close. When {@code lowWater > splitsPerPage},
 * or when ranked/best-first polling retains partially-drained pages across refills, additional
 * planned pages can overlap until pending splits exceed {@code lowWater} or retained pages drain.
 */
public final class ExternalSliceQueue {

    private static final Logger logger = LogManager.getLogger(ExternalSliceQueue.class);

    /** Lock-free path: data nodes, and coordinator scans that listed eagerly. */
    private static final PrefetchedPage NOT_ABANDONED = new PrefetchedPage(FileList.EMPTY, null, List.of(), null, null, null, null);

    @Nullable
    private final ExternalSplit[] splits;
    @Nullable
    private final AtomicInteger index;

    /** Continuation path: coordinator paged listing. {@code lock} null means the array path. */
    @Nullable
    private final Object lock;
    @Nullable
    private final ArrayDeque<QueuedSplit> pending;
    @Nullable
    private volatile ListingContinuation continuation;
    @Nullable
    private volatile Refill refill;
    @Nullable
    private SubscribableListener<Void> inFlight;
    /**
     * Single-flight waiter parked when {@code pending} is empty and planning is deferred while
     * {@link #residentFiles} is still non-zero (for example a dispatch-held page). Woken once
     * residency drops, the queue closes, or a failure is recorded.
     */
    @Nullable
    private SubscribableListener<Void> deferredWaiter;
    /**
     * In-flight LIST+filter of the next page. Distinct from waiter {@link #inFlight}:
     * producers do not park on this unless they have already decided to refill.
     */
    @Nullable
    private SubscribableListener<Void> prefetchInFlight;
    @Nullable
    private Releasable prefetchCancel;
    @Nullable
    private PrefetchedPage prefetched;
    @Nullable
    private Prefetch prefetch;
    @Nullable
    private PlanPage planPage;
    /**
     * True after {@link #dropPrefetch()}: do not store or plan a prefetch page. Volatile so
     * in-flight LIST can observe cancel without the queue lock.
     */
    private volatile boolean prefetchDropped;
    /** When true, a landed prefetch is dropped without {@link PlanPage#plan}. */
    @Nullable
    private volatile BooleanSupplier skipPlan;
    @Nullable
    private volatile Predicate<ExternalSplit> thresholdSkip;
    @Nullable
    private volatile SplitThresholdSkip.SplitOrder splitOrder;
    @Nullable
    private ArrayDeque<RankedEntry> rankedPending;
    /** Tracks skips of the current head entry during preferred broker polls so no head split pins a page lease. */
    @Nullable
    private QueuedSplit headSkipEntry;
    private int headSkipCount;
    private final AtomicInteger skippedByThreshold = new AtomicInteger();
    /** Splits returned by {@link #nextSplit()} that the producer has not {@link #releaseClaim()}ed. */
    private int claimed;
    @Nullable
    private SubscribableListener<Void> noClaimedFuture;
    private int discovered;
    private final List<String> pageWarnings = new ArrayList<>();
    /** Start refill when {@code pending.size() <= lowWater}. Zero on LIMIT and the array path. */
    private final int lowWater;
    /** Coalesce refill pages to this floor. Zero means leave listing order (paged LIMIT). */
    private final int coalesceFloor;
    /** Sorted candidate node IDs for affinity-bucketed refill coalescing; empty disables bucketing. */
    private volatile List<String> affinityNodeIds = List.of();
    private final Set<PageLease> pageLeases;
    private int residentFiles;
    private volatile boolean strictResidency;
    @Nullable
    private volatile IntSupplier maxDiscoveredFiles;
    @Nullable
    private final BooleanSupplier seedCancelSignal;
    /**
     * Task-level cancel for fire-and-forget low-water kicks. First writer wins so a later
     * waiter {@link #refill(BooleanSupplier)} cannot wrap this supplier or swap in a
     * per-driver {@code buffer::readCancelled}.
     */
    @Nullable
    private volatile BooleanSupplier cancelSignal;
    /** Set by {@link #failRefill}; {@link #refill} surfaces it after pending drains. */
    @Nullable
    private volatile Exception failure;
    /** Set by {@link #close()} and {@link #failRefill}; {@link #finishAppend} must not append. */
    private volatile boolean closed;
    /** True after clean EOF append until detached cleanup settles and statsFold publishes or fails. */
    private boolean eofCleanupPending;
    /** True once {@link #statsFold} has been claimed for single-winner {@code onResponse}/{@code onFailure} settlement. */
    private boolean statsFoldSettled;
    private boolean statsFoldTaken;
    private boolean statsFoldConsumerClosed;
    @Nullable
    private Page statsFoldPage;
    /** Coordinator handle for slot fan-out continuations; closed on drop, failure, exhaustion, transition off fan-out, or queue close. */
    @Nullable
    private final Releasable fanOut;
    private boolean fanOutClosed;
    @Nullable
    private final ExternalPlanningIo planningIo;
    @Nullable
    private volatile Consumer<PrefetchedPage> prefetchPublisher;
    @Nullable
    private final PagedStatsFoldSpec.Accumulator statsAccumulator;
    @Nullable
    private final SubscribableListener<Page> statsFold;
    private int admittedFiles;
    @Nullable
    private final RemoteSplitRefill remoteRefill;
    private boolean remoteExhausted;

    /** Payload carried across the page boundary only when an eligible listing reaches EOF. */
    public record EofPromotion(ListingCacheKey key, long listedSoFar, long startGen, @Nullable String listedFromToken, long chainId) {}

    /**
     * One prefetched LIST+filter page awaiting consumption on {@link #refill}. {@code resume} is
     * the token for the page after this one ({@code null} means this was the last listing page);
     * {@code listedFrom} is the continuation token this LIST used so a raced load cannot append
     * the same page twice. Clears {@link #files} via {@link #releaseFiles()} once split planning
     * takes ownership so shrinking retries do not retain the old slice after refunding its lease.
     */
    public static final class PrefetchedPage {
        @Nullable
        private FileList files;
        @Nullable
        private final ListingResume resume;
        private final List<String> warnings;
        @Nullable
        private final ListingResume listedFrom;
        @Nullable
        private final Releasable listingReservation;
        @Nullable
        private final ListingCacheKey prefixKey;
        @Nullable
        private final EofPromotion eof;

        public PrefetchedPage(
            FileList files,
            @Nullable ListingResume resume,
            List<String> warnings,
            @Nullable ListingResume listedFrom,
            @Nullable Releasable listingReservation,
            @Nullable ListingCacheKey prefixKey,
            @Nullable EofPromotion eof
        ) {
            this.files = files;
            this.resume = resume;
            this.warnings = warnings == null ? List.of() : List.copyOf(warnings);
            this.listedFrom = listedFrom;
            this.listingReservation = listingReservation;
            this.prefixKey = prefixKey;
            this.eof = eof;
        }

        public PrefetchedPage(
            FileList files,
            @Nullable ListingResume resume,
            List<String> warnings,
            @Nullable ListingResume listedFrom,
            @Nullable Releasable listingReservation
        ) {
            this(files, resume, warnings, listedFrom, listingReservation, null, null);
        }

        public PrefetchedPage(FileList files, @Nullable ListingResume resume, List<String> warnings, @Nullable ListingResume listedFrom) {
            this(files, resume, warnings, listedFrom, null, null, null);
        }

        public FileList files() {
            return files;
        }

        @Nullable
        public ListingResume resume() {
            return resume;
        }

        public List<String> warnings() {
            return warnings;
        }

        @Nullable
        public ListingResume listedFrom() {
            return listedFrom;
        }

        @Nullable
        public Releasable listingReservation() {
            return listingReservation;
        }

        @Nullable
        public ListingCacheKey prefixKey() {
            return prefixKey;
        }

        @Nullable
        public EofPromotion eof() {
            return eof;
        }

        void releaseFiles() {
            files = null;
        }
    }

    public ExternalSliceQueue(List<ExternalSplit> splits) {
        this(splits, null);
    }

    public ExternalSliceQueue(List<ExternalSplit> splits, @Nullable ListingContinuation continuation) {
        this(splits, continuation, 0, 0);
    }

    /**
     * Continuation queue with a low-water refill watermark and a coalescing floor for later pages.
     * {@code lowWater = 0} is the LIMIT path. A reducing scan passes {@code instanceCount} for both.
     * When {@link ListingContinuation#pagedStatsFoldSpec()} is set, Page 1 and refill splits are
     * classified through the accumulator before coalescing unservable remainder splits.
     */
    public ExternalSliceQueue(List<ExternalSplit> splits, @Nullable ListingContinuation continuation, int lowWater, int coalesceFloor) {
        if (splits == null) {
            throw new IllegalArgumentException("splits must not be null");
        }
        if (lowWater < 0) {
            throw new IllegalArgumentException("lowWater cannot be negative");
        }
        if (coalesceFloor < 0) {
            throw new IllegalArgumentException("coalesceFloor cannot be negative");
        }
        this.lowWater = continuation == null ? 0 : lowWater;
        this.coalesceFloor = continuation == null ? 0 : coalesceFloor;
        this.pageLeases = continuation == null ? null : new LinkedHashSet<>();
        this.remoteRefill = null;
        this.remoteExhausted = true;
        if (continuation == null) {
            this.splits = splits.toArray(ExternalSplit[]::new);
            this.index = new AtomicInteger(0);
            this.lock = null;
            this.pending = null;
            this.continuation = null;
            this.fanOut = null;
            this.planningIo = null;
            this.seedCancelSignal = null;
            this.statsAccumulator = null;
            this.statsFold = null;
            this.discovered = this.splits.length;
            this.residentFiles = 0;
        } else {
            this.splits = null;
            this.index = null;
            this.lock = new Object();
            this.pending = new ArrayDeque<>(splits.size());
            Releasable firstPage = continuation.planningReservation();
            this.continuation = firstPage == null ? continuation : continuation.withoutPlanningReservation();
            this.fanOut = continuation.resume().fanOut();
            this.planningIo = continuation.planningIo();
            this.seedCancelSignal = continuation.seed().isCancelled();
            PagedStatsFoldSpec statsFoldSpec = continuation.pagedStatsFoldSpec();
            this.statsAccumulator = statsFoldSpec == null ? null : new PagedStatsFoldSpec.Accumulator(statsFoldSpec);
            this.statsFold = statsFoldSpec == null ? null : new SubscribableListener<>();
            int pageFiles = Math.max(fileCount(splits), (int) Math.min(Integer.MAX_VALUE, continuation.resume().keptSoFar()));
            this.admittedFiles = pageFiles;
            ClassifiedPage classified = classifyPage(splits, pageFiles, true);
            this.residentFiles = classified.residentFiles();
            List<ExternalSplit> queueSplits = classified.queueSplits();
            this.discovered = queueSplits.size();
            if (queueSplits.isEmpty() == false) {
                PageLease firstLease = new PageLease(queueSplits.size(), this.residentFiles, firstPage);
                this.pageLeases.add(firstLease);
                for (ExternalSplit split : queueSplits) {
                    this.pending.add(new QueuedSplit(split, firstLease));
                }
            } else {
                Releasables.close(firstPage);
            }
        }
    }

    private ExternalSliceQueue(List<ExternalSplit> splits, RemoteSplitRefill remoteRefill, int lowWater) {
        if (splits == null) {
            throw new IllegalArgumentException("splits must not be null");
        }
        if (remoteRefill == null) {
            throw new IllegalArgumentException("remoteRefill must not be null");
        }
        if (lowWater < 0) {
            throw new IllegalArgumentException("lowWater cannot be negative");
        }
        this.lowWater = lowWater;
        this.coalesceFloor = 0;
        this.pageLeases = null;
        this.splits = null;
        this.index = null;
        this.lock = new Object();
        this.pending = new ArrayDeque<>(splits.size());
        this.continuation = null;
        this.fanOut = null;
        this.planningIo = null;
        this.seedCancelSignal = null;
        this.statsAccumulator = null;
        this.statsFold = null;
        this.remoteRefill = remoteRefill;
        this.remoteExhausted = false;
        this.discovered = splits.size();
        this.residentFiles = 0;
        for (ExternalSplit split : splits) {
            this.pending.add(new QueuedSplit(split, null));
        }
    }

    /**
     * Builds a lock-backed queue for workers that read initial seed splits and pull subsequent
     * batches from a coordinator broker via {@code remoteRefill}. Leaves {@link #hasContinuation()}
     * {@code false} so local paged listing wiring stays inactive.
     */
    public static ExternalSliceQueue forRemotePull(List<ExternalSplit> initialSplits, RemoteSplitRefill remoteRefill, int lowWater) {
        return new ExternalSliceQueue(initialSplits, remoteRefill, lowWater);
    }

    /** Batch returned by a {@link RemoteSplitRefill} pull from the coordinator broker. */
    public record RemoteBatch(List<ExternalSplit> splits, boolean eof, List<String> warnings) {
        public RemoteBatch {
            splits = splits == null ? List.of() : List.copyOf(splits);
            warnings = warnings == null ? List.of() : List.copyOf(warnings);
        }
    }

    /** Loads the next batch of splits from a remote coordinator broker. */
    @FunctionalInterface
    public interface RemoteSplitRefill {
        void load(BooleanSupplier isCancelled, ActionListener<RemoteBatch> listener);
    }

    /**
     * Loads the next listing page. Invoked on {@code esql_external_io} with cancel installed.
     * Used for the first refill (no prefetch) and as a fallback when prefetch is not wired.
     */
    @FunctionalInterface
    public interface Refill {
        void load(ListingContinuation continuation, BooleanSupplier isCancelled, ActionListener<SplitDiscoveryResult> listener);
    }

    /**
     * LIST+filter of the next page. Does not plan survivors. At most one call is outstanding.
     * {@code abortBeforeList} covers pre-HTTP stop (task cancel, drop, close, or skip-plan).
     */
    @FunctionalInterface
    public interface Prefetch {
        void load(ListingContinuation continuation, BooleanSupplier abortBeforeList, ActionListener<PrefetchedPage> listener);
    }

    /**
     * Plans a {@link PrefetchedPage} into splits. Called from {@link #refill} only while
     * {@code noFurtherCandidates} is still false at the producer.
     * <p>
     * Ownership contract: once {@link #plan} is entered without throwing synchronously, the
     * implementation owns {@code page.listingReservation()} across normal return as well as
     * asynchronous {@code listener} completion or failure. If {@link #plan} throws synchronously
     * before handing off, {@link ExternalSliceQueue} retains ownership, closes
     * {@code page.listingReservation()}, and settles {@code listener}.
     */
    @FunctionalInterface
    public interface PlanPage {
        void plan(
            PrefetchedPage page,
            ListingContinuation continuation,
            BooleanSupplier isCancelled,
            ActionListener<SplitDiscoveryResult> listener
        );
    }

    /**
     * {@link #remaining()} and {@link #needsRefill()} from one lock hold.
     * Separate calls can disagree: a sibling append in the gap leaves remaining 0 and
     * needsRefill false, and the producer exits while splits sit in pending.
     */
    public record ListingState(int remaining, boolean needsRefill) {}

    /** Installs the page loader. First writer wins so shared-queue drivers do not replace it. */
    public void setRefill(Refill refill) {
        if (lock == null) {
            return;
        }
        synchronized (lock) {
            if (this.refill == null) {
                this.refill = refill;
            }
        }
    }

    /** Installs LIST+filter prefetch. First writer wins. No-op on the array path. */
    public void setPrefetch(Prefetch prefetch) {
        if (lock == null) {
            return;
        }
        synchronized (lock) {
            if (this.prefetch == null) {
                this.prefetch = prefetch;
            }
        }
    }

    /** Installs planning of a prefetched listing. First writer wins. No-op on the array path. */
    public void setPlanPage(PlanPage planPage) {
        if (lock == null) {
            return;
        }
        synchronized (lock) {
            if (this.planPage == null) {
                this.planPage = planPage;
            }
        }
    }

    // Reorders queued splits using precomputed SplitOrder ranks. Must be called before any split
    // is claimed; when assertions are disabled, a late call is a safe no-op so a split-ordering
    // heuristic can never fail a query. On paged listings, later pages are ranked and sorted
    // outside the lock, then merged into the already-sorted pending queue.
    void setFolderThresholdSupplier(@Nullable Supplier<DynamicThreshold> supplier) {
        if (fanOut instanceof FileSplitProvider.SlotListingCoordinator coordinator) {
            coordinator.setThresholdSupplier(supplier);
        }
    }

    void reorder(SplitThresholdSkip.SplitOrder order) {
        if (order == null) {
            assert false : "split order must not be null";
            return;
        }
        if (lock == null) {
            if (index.get() != 0) {
                assert false : "cannot reorder splits after claims have started";
                return;
            }
            if (splits.length > 1) {
                SplitThresholdSkip.RankedSplit[] ranked = order.rankAndSort(Arrays.asList(splits));
                if (index.get() != 0) {
                    assert false : "cannot reorder splits after claims have started";
                    return;
                }
                for (int i = 0; i < ranked.length; i++) {
                    splits[i] = ranked[i].split();
                }
            }
            return;
        }
        while (true) {
            List<QueuedSplit> snapshot;
            int snapshotDiscovered;
            synchronized (lock) {
                if (claimed != 0 || discovered != pendingSizeLocked()) {
                    assert false : "cannot reorder splits after claims have started";
                    return;
                }
                snapshotDiscovered = discovered;
                if (rankedPending != null) {
                    snapshot = new ArrayList<>(rankedPending.size());
                    for (RankedEntry entry : rankedPending) {
                        snapshot.add(new QueuedSplit(entry.ranked().split(), entry.lease()));
                    }
                } else {
                    snapshot = new ArrayList<>(pending);
                }
            }
            RankedEntry[] ranked = rankAndSortEntries(order, snapshot);
            synchronized (lock) {
                if (claimed != 0 || discovered != pendingSizeLocked()) {
                    assert false : "cannot reorder splits after claims have started";
                    return;
                }
                if (discovered != snapshotDiscovered) {
                    continue;
                }
                this.splitOrder = order;
                pending.clear();
                this.rankedPending = new ArrayDeque<>(ranked.length);
                for (RankedEntry entry : ranked) {
                    this.rankedPending.addLast(entry);
                }
                return;
            }
        }
    }

    private static RankedEntry[] rankAndSortEntries(SplitThresholdSkip.SplitOrder order, List<QueuedSplit> entries) {
        RankedEntry[] ranked = new RankedEntry[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            QueuedSplit entry = entries.get(i);
            ranked[i] = new RankedEntry(order.rank(entry.split()), entry.lease());
        }
        if (ranked.length > 1) {
            Arrays.sort(ranked, (a, b) -> order.compareRanked(a.ranked(), b.ranked()));
        }
        return ranked;
    }

    /**
     * LIST+filter of page 2 while page 1 is still being read. Reducing scans only
     * ({@code lowWater > 0}): LIMIT must not issue a second LIST before page 1 can
     * satisfy the query. No-op when prefetch is not wired or already in flight.
     */
    public void kickPrefetch() {
        if (lock == null || lowWater == 0) {
            return;
        }
        // Hold page-2 prefetch only while best-first page-1 speculative hold is actively engaged.
        if (fanOut instanceof FileSplitProvider.SlotListingCoordinator coordinator && coordinator.isHoldingSpeculativeForPageOne()) {
            return;
        }
        final ListingContinuation cont;
        final Prefetch loader;
        final SubscribableListener<Void> started;
        synchronized (lock) {
            if (canStartPrefetchLocked() == false) {
                return;
            }
            started = new SubscribableListener<>();
            prefetchInFlight = started;
            cont = continuation;
            loader = prefetch;
        }
        startPrefetch(cont, started, loader);
    }

    /**
     * Live TopN skip predicate, evaluated at claim time so the threshold can tighten while
     * splits wait. {@code null} disables skip. First writer wins so shared-queue drivers
     * keep one predicate.
     */
    public void setThresholdSkip(@Nullable Predicate<ExternalSplit> thresholdSkip) {
        if (this.thresholdSkip == null) {
            this.thresholdSkip = thresholdSkip;
        }
    }

    /**
     * When true, a landed prefetch is not planned. First writer wins. Closes over the
     * factory's {@code noFurtherCandidates} so a LIMIT that filled while LIST ran
     * appends nothing.
     */
    public void setSkipPlan(BooleanSupplier skipPlan) {
        if (this.skipPlan == null) {
            this.skipPlan = skipPlan;
        }
    }

    void setPrefetchPublisher(Consumer<PrefetchedPage> prefetchPublisher) {
        if (this.prefetchPublisher == null) {
            this.prefetchPublisher = prefetchPublisher;
        }
    }

    void setMaxDiscoveredFiles(@Nullable IntSupplier maxDiscoveredFiles) {
        if (this.maxDiscoveredFiles == null) {
            this.maxDiscoveredFiles = maxDiscoveredFiles;
        }
    }

    /**
     * Enables strict coordinator-broker residency bounds (at most 2 active planned pages plus 1
     * prefetched page, and deferring background refills that would exceed {@code max_discovered_files}
     * without discarding consumed pages). Defaults to {@code false} so single-node scans keep
     * their existing overlap.
     */
    public void enableStrictResidency() {
        strictResidency = true;
    }

    boolean strictResidency() {
        return strictResidency;
    }

    private void publishDroppedPrefetch(@Nullable PrefetchedPage page) {
        Consumer<PrefetchedPage> publisher = prefetchPublisher;
        if (page != null && publisher != null) {
            publisher.accept(page);
        }
    }

    /** Splits dropped at {@link #nextSplit()} / {@link #nextSplits(int)} because the live TopN threshold dominates them. */
    public int skippedByThreshold() {
        return skippedByThreshold.get();
    }

    /** Test accessor: a LIST+filter page is stored and not yet planned. */
    boolean hasPrefetchedPage() {
        if (lock == null) {
            return false;
        }
        synchronized (lock) {
            return prefetched != null;
        }
    }

    /** Test accessor: LIST+filter of the next page is in flight. */
    boolean isPrefetchInFlight() {
        if (lock == null) {
            return false;
        }
        synchronized (lock) {
            return prefetchInFlight != null && prefetchInFlight.isDone() == false;
        }
    }

    /** Test accessor: number of planned pages currently holding reservations in this queue. */
    int pageLeaseCountForTest() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return pageLeases.size();
        }
    }

    record QueuePageSnapshot(int plannedPages, int prefetchedPages) {
        int totalPages() {
            return plannedPages + prefetchedPages;
        }
    }

    /** Test accessor: atomic snapshot of planned and published prefetched pages under {@code lock}. */
    QueuePageSnapshot pageSnapshotForTest() {
        if (lock == null) {
            return new QueuePageSnapshot(0, 0);
        }
        synchronized (lock) {
            return new QueuePageSnapshot(pageLeases.size(), prefetched != null ? 1 : 0);
        }
    }

    boolean holdsLockForTest() {
        return lock != null && Thread.holdsLock(lock);
    }

    public boolean hasContinuation() {
        return continuation != null;
    }

    /**
     * True when the claimed list is empty and another LIST page may still produce splits.
     * The producer parks on {@link #refill(BooleanSupplier)} rather than finishing.
     */
    public boolean needsRefill() {
        return listingState().needsRefill();
    }

    private boolean hasRemoteRefillLocked() {
        return remoteRefill != null && remoteExhausted == false && closed == false;
    }

    /**
     * Remaining count and refill flag under one lock. Use this instead of calling
     * {@link #remaining()} then {@link #needsRefill()}.
     */
    public ListingState listingState() {
        if (lock == null) {
            return new ListingState(Math.max(0, splits.length - index.get()), false);
        }
        synchronized (lock) {
            return new ListingState(
                pendingSizeLocked(),
                pendingIsEmptyLocked() && (continuation != null || hasRemoteRefillLocked() || failure != null || eofCleanupPending)
            );
        }
    }

    @Nullable
    public Exception refillFailure() {
        return failure;
    }

    /**
     * Single-flight load of the next page. Completes when splits have been appended or the
     * listing is exhausted. A second caller while a load is in flight shares that listener.
     * Prefetch of page N+1 is a separate slot and is not this listener.
     */
    /**
     * Records a genuine consumer or broker park waiting on an in-flight continuation refill.
     * Called strictly at actual park sites rather than inside {@link #refill(BooleanSupplier)} so
     * low-water kicks and ready/synchronous prefetch hits never inflate {@code external_listing_empty_waits}.
     */
    public void recordEmptyWait() {
        if (planningIo != null) {
            planningIo.incRefillEmptyWaits();
        }
    }

    public SubscribableListener<Void> refill(BooleanSupplier isCancelled) {
        if (lock == null) {
            return SubscribableListener.nullSuccess();
        }
        final SubscribableListener<Void> listener;
        final SubscribableListener<Void> deferred;
        final ListingContinuation cont;
        final Refill loader;
        final RemoteSplitRefill remoteLoader;
        final PrefetchedPage ready;
        final PrefetchedPage discarded;
        final SubscribableListener<Void> waitingPrefetch;
        final PlanPage planner;
        final boolean closeOnSkip;
        synchronized (lock) {
            if (inFlight != null && inFlight.isDone() == false) {
                return inFlight;
            }
            if (failure != null) {
                SubscribableListener<Void> failed = new SubscribableListener<>();
                failed.onFailure(failure);
                return failed;
            }
            closeOnSkip = closed == false && skipPlan();
            if (closed || closeOnSkip || (continuation == null && hasRemoteRefillLocked() == false) || pendingSizeLocked() > lowWater) {
                listener = null;
                deferred = null;
                remoteLoader = null;
                cont = null;
                ready = null;
                discarded = null;
                waitingPrefetch = null;
                planner = null;
                loader = null;
            } else if (remoteRefill != null) {
                listener = new SubscribableListener<>();
                inFlight = listener;
                deferred = null;
                remoteLoader = remoteRefill;
                cont = null;
                loader = null;
                ready = null;
                discarded = null;
                waitingPrefetch = null;
                planner = null;
            } else {
                remoteLoader = null;
                PrefetchedPage stored = prefetched;
                PrefetchedPage discardedMismatch = null;
                if (stored != null && matchesContinuation(stored, continuation) == false) {
                    discardedMismatch = stored;
                    prefetched = null;
                    stored = null;
                }
                discarded = discardedMismatch;
                if (strictResidency && shouldDeferRefillLocked(stored)) {
                    listener = null;
                    deferred = pendingIsEmptyLocked() ? getOrCreateDeferredWaiterLocked() : null;
                    cont = null;
                    ready = null;
                    waitingPrefetch = null;
                    planner = null;
                    loader = null;
                } else {
                    listener = new SubscribableListener<>();
                    inFlight = listener;
                    deferred = null;
                    cont = continuation;
                    ready = stored;
                    waitingPrefetch = prefetchInFlight;
                    planner = planPage;
                    loader = refill;
                }
            }
        }
        disposePrefetched(discarded, false);
        if (remoteLoader != null) {
            loadRemoteAndAppend(isCancelled, listener, remoteLoader);
            return listener;
        }
        if (listener == null) {
            if (closeOnSkip) {
                close();
            }
            return deferred != null ? deferred : SubscribableListener.nullSuccess();
        }
        if (ready != null && planner != null) {
            consumePrefetch(ready, cont, isCancelled, listener, planner);
            return listener;
        }
        if (waitingPrefetch != null) {
            waitingPrefetch.addListener(ActionListener.wrap(v -> onPrefetchSlotDone(isCancelled, listener, loader), e -> {
                final PrefetchedPage detached;
                final ListingContinuation still;
                synchronized (lock) {
                    detached = detachAbandonedIfAbandonedLocked(listener);
                    still = detached != NOT_ABANDONED ? null : continuation;
                }
                if (detached != NOT_ABANDONED) {
                    completeAbandoned(detached, listener);
                    return;
                }
                if (still == null) {
                    succeedRefill(listener);
                    return;
                }
                loadAndAppend(still, isCancelled, listener, loader);
            }));
            return listener;
        }
        loadAndAppend(cont, isCancelled, listener, loader);
        return listener;
    }

    Releasable registerPrefetchCancel(Releasable cancel) {
        if (lock == null || cancel == null) {
            return () -> {};
        }
        synchronized (lock) {
            if (stopPrefetch() == false) {
                prefetchCancel = cancel;
                return () -> {
                    synchronized (lock) {
                        if (prefetchCancel == cancel) {
                            prefetchCancel = null;
                        }
                    }
                };
            }
        }
        StorageRetryCancellation.closeAbortBestEffort(cancel);
        return () -> {};
    }

    /**
     * Drops a stored or in-flight prefetch without planning. Idempotent. Called when the last
     * operator hold is released so a satisfied LIMIT does not plan the extra LIST page.
     * Cancels any in-flight provider LIST and completes an in-flight prefetch listener so a waiter
     * does not hang.
     */
    public void dropPrefetch() {
        if (lock == null) {
            return;
        }
        final SubscribableListener<Void> inflight;
        final PrefetchedPage dropped;
        final boolean shouldPublish;
        final Releasable cancel;
        synchronized (lock) {
            prefetchDropped = true;
            dropped = prefetched;
            prefetched = null;
            inflight = prefetchInFlight;
            prefetchInFlight = null;
            shouldPublish = dropped != null && failure == null && taskCancelled() == false;
            cancel = prefetchCancel;
            prefetchCancel = null;
        }
        try {
            StorageRetryCancellation.closeAbortBestEffort(cancel);
        } finally {
            try {
                disposePrefetched(dropped, shouldPublish);
            } finally {
                try {
                    closeFanOut(false);
                } finally {
                    if (inflight != null && inflight.isDone() == false) {
                        inflight.onResponse(null);
                    }
                }
            }
        }
    }

    private void closeFanOut(boolean allowDuringEofCleanup) {
        if (fanOut == null || lock == null) {
            return;
        }
        synchronized (lock) {
            if (fanOutClosed || (allowDuringEofCleanup == false && eofCleanupPending)) {
                return;
            }
            fanOutClosed = true;
        }
        Releasables.close(fanOut);
    }

    /**
     * Drops prefetch and refunds every page reservation still held. Idempotent. The last operator
     * hold calls this so a cancel or LIMIT stop does not keep page-N split shells on the breaker.
     */
    public void close() {
        List<Releasable> refunds = List.of();
        SubscribableListener<Void> toWake = null;
        Exception abortCause = null;
        boolean waitCleanEof = false;
        try {
            if (lock != null) {
                synchronized (lock) {
                    closed = true;
                    continuation = null;
                    remoteExhausted = true;
                    pending.clear();
                    headSkipEntry = null;
                    headSkipCount = 0;
                    if (rankedPending != null) {
                        rankedPending.clear();
                    }
                    refunds = takeAllPageLeasesLocked();
                    toWake = deferredWaiter;
                    deferredWaiter = null;
                    abortCause = failure;
                    waitCleanEof = eofCleanupPending && failure == null;
                }
            }
            dropPrefetch();
        } finally {
            try {
                Releasables.close(refunds);
            } finally {
                try {
                    if (waitCleanEof == false) {
                        abortStatsFold(abortCause);
                    }
                } finally {
                    settleDeferredWaiter(toWake, abortCause);
                }
            }
        }
    }

    /**
     * Task-level cancel for fire-and-forget low-water kicks. First writer wins. Do not
     * pass a per-driver buffer flag: one driver's hard-cut must not fail the shared refill.
     */
    public void setCancelled(BooleanSupplier cancelled) {
        if (lock == null || cancelled == null) {
            return;
        }
        if (cancelSignal == null) {
            cancelSignal = cancelled;
        }
    }

    private boolean taskCancelled() {
        BooleanSupplier seed = seedCancelSignal;
        BooleanSupplier extra = cancelSignal;
        return (seed != null && seed.getAsBoolean()) || (extra != null && extra.getAsBoolean());
    }

    private boolean stopPrefetch() {
        return taskCancelled() || prefetchDropped || closed || skipPlan();
    }

    public int lowWater() {
        return lowWater;
    }

    public int coalesceFloor() {
        return coalesceFloor;
    }

    /**
     * Sets the candidate node IDs used to bucket coalesced refill pages by HRW preferred owner.
     * Stored as a sorted immutable copy; passing null or an empty list disables affinity bucketing.
     */
    public void setAffinityNodeIds(@Nullable List<String> nodeIds) {
        if (nodeIds == null || nodeIds.isEmpty()) {
            this.affinityNodeIds = List.of();
            return;
        }
        String[] sorted = nodeIds.toArray(String[]::new);
        Arrays.sort(sorted);
        this.affinityNodeIds = List.of(sorted);
    }

    /** Returns the sorted candidate node IDs for affinity-bucketed refill coalescing. */
    public List<String> affinityNodeIds() {
        return affinityNodeIds;
    }

    /**
     * Files still unclaimed: remainder of each held page (decremented per claim) plus a
     * page that has been appended and not yet drained. Low-water overlap can hold two
     * planned pages; a streamed {@code max_discovered_files} near one LIST page may trip
     * on the refill LIST that still sees page N's remainder.
     */
    public int residentFiles() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return residentFiles;
        }
    }

    /**
     * Tracks an already-distributed initial page (such as page 1 held by multi-node coordinator
     * dispatch until worker handoff) against strict residency and {@link #residentFiles()}.
     * Closing the returned handle releases the active page slot, its {@link #residentFiles()}
     * contribution, and {@code reservation}. Returns {@code null} when {@code dispatchedSplits}
     * is empty (closing {@code reservation} immediately).
     */
    @Nullable
    public Releasable holdDispatchedPage(List<ExternalSplit> dispatchedSplits, @Nullable Releasable reservation) {
        if (dispatchedSplits == null) {
            throw new IllegalArgumentException("dispatchedSplits must not be null");
        }
        Releasable releaseOnce = reservation == null ? null : Releasables.releaseOnce(reservation);
        if (lock == null || dispatchedSplits.isEmpty()) {
            Releasables.close(releaseOnce);
            return null;
        }
        int files = fileCount(dispatchedSplits);
        final PageLease lease;
        boolean closeImmediately = false;
        synchronized (lock) {
            if (closed) {
                lease = null;
                closeImmediately = true;
            } else {
                lease = new PageLease(1, files, releaseOnce);
                pageLeases.add(lease);
                residentFiles += files;
            }
        }
        if (closeImmediately) {
            Releasables.close(releaseOnce);
            return () -> {};
        }
        return Releasables.releaseOnce(() -> {
            Releasable refund;
            SubscribableListener<Void> toWake;
            Exception wakeFailure;
            synchronized (lock) {
                refund = lease.takeRelease(this);
                if (pageLeases != null) {
                    pageLeases.remove(lease);
                }
                toWake = takeDeferredWaiterToWakeLocked();
                wakeFailure = failure;
            }
            try {
                Releasables.close(refund);
            } finally {
                settleDeferredWaiter(toWake, wakeFailure);
            }
        });
    }

    public boolean hasPagedStatsFold() {
        return statsAccumulator != null;
    }

    /** Cumulative count of LIST files admitted into this queue before split classification. */
    public int admittedFiles() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return admittedFiles;
        }
    }

    /** Test accessor: number of planned pages with unclaimed splits still in the queue. */
    int activePageCount() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return activePageCountLocked();
        }
    }

    public boolean isStatsFoldDone() {
        return statsFold == null || statsFold.isDone();
    }

    /** Returns a per-waiter listener completed once EOF cleanup succeeds or fails. */
    public SubscribableListener<Void> waitForStatsFold() {
        if (statsFold == null) {
            return SubscribableListener.newSucceeded(null);
        }
        SubscribableListener<Void> waiter = new SubscribableListener<>();
        statsFold.addListener(ActionListener.wrap(ignored -> waiter.onResponse(null), waiter::onFailure));
        return waiter;
    }

    /**
     * Returns and clears the folded INITIAL intermediate page produced after clean queue EOF,
     * or {@code null} when zero splits folded. Throws if the queue failed or closed before EOF.
     */
    @Nullable
    public Page takeStatsFoldPage() throws Exception {
        if (statsFold == null || statsFold.isDone() == false) {
            return null;
        }
        Page[] out = new Page[1];
        Exception[] err = new Exception[1];
        statsFold.addListener(ActionListener.wrap(p -> out[0] = p, e -> err[0] = e));
        if (err[0] != null) {
            throw err[0];
        }
        synchronized (lock) {
            if (statsFoldTaken || statsFoldConsumerClosed) {
                return null;
            }
            statsFoldTaken = true;
            statsFoldPage = null;
            return out[0];
        }
    }

    @Nullable
    Page peekStatsFoldPageForTest() {
        if (statsFold == null || statsFold.isDone() == false) {
            return null;
        }
        Page[] out = new Page[1];
        statsFold.addListener(ActionListener.wrap(p -> out[0] = p, ignored -> {}));
        return out[0];
    }

    private void publishStatsFoldAfterCleanup(boolean eofReached, SubscribableListener<Void> listener) {
        if (eofReached == false || statsFold == null) {
            return;
        }
        Page page = null;
        Throwable abortCause = null;
        boolean settledHere = false;
        try {
            try {
                synchronized (lock) {
                    if (statsFoldSettled == false) {
                        statsFoldSettled = true;
                        settledHere = true;
                        if (failure == null) {
                            if (statsFoldConsumerClosed) {
                                // Consumer already closed before publication: skip allocating/storing a Page.
                                statsFoldTaken = true;
                            } else {
                                page = statsAccumulator.buildPageIfFolded();
                                statsFoldPage = page;
                            }
                        } else {
                            abortCause = failure;
                        }
                    }
                }
            } catch (Throwable t) {
                if (settledHere) {
                    completeStatsFoldFailure(t);
                }
                if (t instanceof Error err) {
                    failRefill(listener, new RuntimeException(err));
                    throw err;
                }
                throw t;
            }
            if (settledHere == false) {
                return;
            }
            if (abortCause != null) {
                completeStatsFoldFailure(abortCause);
                return;
            }
            // SubscribableListener stores the result before notifying callbacks, so ownership of
            // page transfers to statsFold on entry; do not close page if a callback throws.
            statsFold.onResponse(page);
        } finally {
            Page toRelease = null;
            synchronized (lock) {
                eofCleanupPending = false;
                if (statsFoldConsumerClosed && statsFoldTaken == false) {
                    statsFoldTaken = true;
                    toRelease = statsFoldPage;
                    statsFoldPage = null;
                }
            }
            Releasables.close(toRelease);
        }
    }

    private void abortStatsFold(@Nullable Throwable cause) {
        if (statsFold == null) {
            return;
        }
        if (lock != null) {
            synchronized (lock) {
                if (statsFoldSettled || (eofCleanupPending && cause == null)) {
                    return;
                }
                statsFoldSettled = true;
            }
        }
        completeStatsFoldFailure(cause);
    }

    private void completeStatsFoldFailure(@Nullable Throwable cause) {
        Exception err = cause == null
            ? new TaskCancelledException("cancelled")
            : (cause instanceof Exception ex ? ex : new RuntimeException(cause));
        statsFold.onFailure(err);
    }

    /**
     * Releases any untaken MATCH page when the match consumer closes, without discarding a
     * published page during normal scan-side {@link #close()}.
     */
    public void closeStatsFoldConsumer() {
        if (statsFold == null || lock == null) {
            return;
        }
        final Page toRelease;
        synchronized (lock) {
            statsFoldConsumerClosed = true;
            if (statsFoldTaken == false && statsFoldPage != null) {
                statsFoldTaken = true;
                toRelease = statsFoldPage;
                statsFoldPage = null;
            } else {
                toRelease = null;
            }
        }
        Releasables.close(toRelease);
    }

    private int activePageCountLocked() {
        return pageLeases == null ? 0 : pageLeases.size();
    }

    private boolean canAdmitLowWaterLocked(int incomingFiles) {
        if (residentFiles == 0) {
            return true;
        }
        IntSupplier cap = this.maxDiscoveredFiles;
        return cap == null || (long) residentFiles + incomingFiles <= cap.getAsInt();
    }

    private boolean shouldDeferRefillLocked(@Nullable PrefetchedPage candidate) {
        if (strictResidency == false || (pendingIsEmptyLocked() && residentFiles == 0)) {
            return false;
        }
        if (activePageCountLocked() >= 2) {
            return true;
        }
        return candidate != null && candidate.files() != null && canAdmitLowWaterLocked(candidate.files().fileCount()) == false;
    }

    boolean deferListedPageIfCapExceeded(ListingContinuation cont, FileSplitProvider.ListedPage listed) {
        if (lock == null || strictResidency == false || listed == null) {
            return false;
        }
        synchronized (lock) {
            if (closed
                || failure != null
                || (pendingIsEmptyLocked() && residentFiles == 0)
                || prefetched != null
                || continuation == null
                || Objects.equals(cont.resume(), continuation.resume()) == false
                || canAdmitLowWaterLocked(listed.files().fileCount())) {
                return false;
            }
            prefetched = listed.toPrefetch(cont.resume());
            return true;
        }
    }

    private SubscribableListener<Void> getOrCreateDeferredWaiterLocked() {
        if (deferredWaiter == null || deferredWaiter.isDone()) {
            deferredWaiter = new SubscribableListener<>();
        }
        return deferredWaiter;
    }

    @Nullable
    private SubscribableListener<Void> takeDeferredWaiterToWakeLocked() {
        if (deferredWaiter == null) {
            return null;
        }
        if (closed == false && failure == null && skipPlan() == false && pendingIsEmptyLocked() && shouldDeferRefillLocked(prefetched)) {
            return null;
        }
        SubscribableListener<Void> waiter = deferredWaiter;
        deferredWaiter = null;
        return waiter;
    }

    private static void settleDeferredWaiter(@Nullable SubscribableListener<Void> waiter, @Nullable Exception failure) {
        if (waiter != null && waiter.isDone() == false) {
            if (failure != null) {
                waiter.onFailure(failure);
            } else {
                waiter.onResponse(null);
            }
        }
    }

    boolean isRefillInFlight() {
        if (lock == null) {
            return false;
        }
        synchronized (lock) {
            return inFlight != null && inFlight.isDone() == false;
        }
    }

    private void onPrefetchSlotDone(BooleanSupplier isCancelled, SubscribableListener<Void> listener, Refill loader) {
        final PrefetchedPage detached;
        final PrefetchedPage landed;
        final ListingContinuation still;
        final PlanPage stillPlanner;
        final PrefetchedPage mismatched;
        boolean deferred = false;
        synchronized (lock) {
            detached = detachAbandonedIfAbandonedLocked(listener);
            if (detached != NOT_ABANDONED || continuation == null) {
                if (detached == NOT_ABANDONED && inFlight == listener) {
                    inFlight = null;
                }
                landed = null;
                still = null;
                stillPlanner = null;
                mismatched = null;
            } else {
                PrefetchedPage stored = prefetched;
                PrefetchedPage bad = null;
                if (stored != null && matchesContinuation(stored, continuation) == false) {
                    bad = stored;
                    prefetched = null;
                    stored = null;
                }
                mismatched = bad;
                if (strictResidency && shouldDeferRefillLocked(stored)) {
                    if (inFlight == listener) {
                        inFlight = null;
                    }
                    deferred = pendingIsEmptyLocked();
                    landed = null;
                    still = null;
                    stillPlanner = null;
                } else {
                    landed = stored;
                    still = continuation;
                    stillPlanner = planPage;
                }
            }
        }
        if (detached != NOT_ABANDONED) {
            completeAbandoned(detached, listener);
            return;
        }
        disposePrefetched(mismatched, false);
        if (still == null && landed == null) {
            if (deferred) {
                completeDeferredOrSucceedRefill(listener);
            } else {
                succeedRefill(listener);
            }
            return;
        }
        if (landed != null && stillPlanner != null) {
            consumePrefetch(landed, still, isCancelled, listener, stillPlanner);
        } else {
            loadAndAppend(still, isCancelled, listener, loader);
        }
    }

    private void consumePrefetch(
        PrefetchedPage page,
        ListingContinuation cont,
        BooleanSupplier isCancelled,
        SubscribableListener<Void> listener,
        PlanPage planner
    ) {
        if (isCancelled.getAsBoolean()) {
            failRefill(listener, new TaskCancelledException("cancelled"));
            return;
        }
        final PrefetchedPage detached;
        final boolean alreadyClosed;
        synchronized (lock) {
            detached = detachAbandonedIfAbandonedLocked(listener);
            alreadyClosed = closed;
            if (detached == NOT_ABANDONED && alreadyClosed == false && prefetched == page) {
                prefetched = null;
            }
        }
        if (detached != NOT_ABANDONED) {
            completeAbandoned(detached, listener);
            return;
        }
        if (alreadyClosed) {
            settleClosed(listener);
            return;
        }
        if (closed) {
            closeAndSettleDetached(page, listener, false, null);
            return;
        }
        BooleanSupplier boundCancelled = () -> closed || skipPlan() || isCancelled.getAsBoolean();
        try {
            planner.plan(page, cont, boundCancelled, ActionListener.wrap(result -> {
                try {
                    finishAppend(result, listener);
                } catch (Exception e) {
                    failRefill(listener, e);
                }
            }, e -> handleAsyncRefillFailure(listener, isCancelled, e)));
        } catch (Exception e) {
            boolean settleCancel = shouldSettleClosedCancellation(isCancelled, e);
            closeAndSettleDetached(page, listener, settleCancel && closed == false && skipPlan(), settleCancel ? null : e);
        }
    }

    private void closeAndSettleDetached(
        @Nullable PrefetchedPage page,
        SubscribableListener<Void> listener,
        boolean closeOnSkip,
        @Nullable Exception syncFailure
    ) {
        Throwable failure = syncFailure != null ? syncFailure : this.failure;
        Error fatal = null;
        try {
            try {
                disposePrefetched(page, false);
            } catch (Throwable closeErr) {
                if (closeErr instanceof Error err) {
                    fatal = err;
                }
                if (failure == null) {
                    failure = closeErr;
                } else if (failure != closeErr) {
                    failure.addSuppressed(closeErr);
                }
            }
            if (closeOnSkip) {
                try {
                    close();
                } catch (Throwable closeErr) {
                    if (closeErr instanceof Error err) {
                        if (fatal == null) {
                            fatal = err;
                        } else if (fatal != err) {
                            fatal.addSuppressed(err);
                        }
                    }
                    if (failure == null) {
                        failure = closeErr;
                    } else if (failure != closeErr) {
                        failure.addSuppressed(closeErr);
                    }
                }
            }
        } finally {
            settleClosed(listener, failure);
        }
        if (fatal != null) {
            throw fatal;
        }
    }

    private void loadAndAppend(ListingContinuation cont, BooleanSupplier isCancelled, SubscribableListener<Void> listener, Refill loader) {
        if (cont == null) {
            succeedRefill(listener);
            return;
        }
        if (closed || skipPlan()) {
            closeOnSkipAndSettle(closed == false && skipPlan(), listener, failure);
            return;
        }
        if (loader == null) {
            failRefill(listener, new IllegalStateException("paged listing refill is not wired"));
            return;
        }
        BooleanSupplier boundCancelled = () -> closed || skipPlan() || isCancelled.getAsBoolean();
        try {
            loader.load(cont, boundCancelled, ActionListener.wrap(result -> {
                if (result == null) {
                    completeDeferredOrSucceedRefill(listener);
                    return;
                }
                try {
                    finishAppend(result, listener);
                } catch (Exception e) {
                    failRefill(listener, e);
                }
            }, e -> handleAsyncRefillFailure(listener, isCancelled, e)));
        } catch (Exception e) {
            handleAsyncRefillFailure(listener, isCancelled, e);
        }
    }

    private void completeDeferredOrSucceedRefill(SubscribableListener<Void> listener) {
        SubscribableListener<Void> parkOn = null;
        SubscribableListener<Void> toWake = null;
        Exception wakeFailure = null;
        synchronized (lock) {
            if (inFlight == listener) {
                inFlight = null;
            }
            if (closed == false
                && skipPlan() == false
                && failure == null
                && continuation != null
                && pendingIsEmptyLocked()
                && strictResidency
                && shouldDeferRefillLocked(prefetched)) {
                if (deferredWaiter == null || deferredWaiter.isDone()) {
                    deferredWaiter = listener;
                    return;
                }
                parkOn = deferredWaiter;
            } else {
                toWake = takeDeferredWaiterToWakeLocked();
                wakeFailure = failure;
            }
        }
        if (parkOn != null) {
            parkOn.addListener(ActionListener.wrap(v -> {
                if (listener.isDone() == false) {
                    listener.onResponse(null);
                }
            }, e -> {
                if (listener.isDone() == false) {
                    listener.onFailure(e);
                }
            }));
            return;
        }
        try {
            if (listener.isDone() == false) {
                listener.onResponse(null);
            }
        } finally {
            settleDeferredWaiter(toWake, wakeFailure);
        }
    }

    private void settleClosed(SubscribableListener<Void> listener) {
        settleClosed(listener, this.failure);
    }

    private void settleClosed(SubscribableListener<Void> listener, @Nullable Throwable failure) {
        if (failure != null) {
            failRefill(listener, failure instanceof Exception ex ? ex : new RuntimeException(failure));
        } else {
            succeedRefill(listener);
        }
    }

    private void finishAppend(SplitDiscoveryResult result, SubscribableListener<Void> listener) {
        final ListingContinuation prefetchCont;
        final Prefetch loader;
        final SubscribableListener<Void> started;
        final Releasable leftover;
        final boolean drop;
        final boolean closeOnSkip;
        final Exception storedFailure;
        final boolean dropPrefetchOnDone;
        final boolean fanOutDone;
        final boolean eofReached;
        boolean owned = false;
        try {
            SplitThresholdSkip.SplitOrder order = this.splitOrder;
            SplitThresholdSkip.RankedSplit[] sortedPage = order != null && statsAccumulator == null && result.splits().isEmpty() == false
                ? order.rankAndSort(result.splits())
                : null;
            long[] preCoalesce = planningIo != null ? sumPreCoalesceSplits(result.splits()) : null;
            synchronized (lock) {
                closeOnSkip = closed == false && skipPlan();
                if (closed || closeOnSkip) {
                    if (inFlight == listener) {
                        inFlight = null;
                    }
                    leftover = result.planningReservation();
                    owned = true;
                    drop = true;
                    dropPrefetchOnDone = false;
                    fanOutDone = false;
                    eofReached = false;
                    storedFailure = failure;
                    started = null;
                    prefetchCont = null;
                    loader = null;
                } else {
                    leftover = appendPage(result, sortedPage, order, preCoalesce);
                    owned = true;
                    drop = false;
                    eofReached = continuation == null;
                    if (eofReached && statsFold != null) {
                        eofCleanupPending = true;
                    }
                    dropPrefetchOnDone = eofReached;
                    fanOutDone = eofReached || (fanOut != null && continuation.resume().fanOut() != fanOut);
                    storedFailure = null;
                    if (canStartPrefetchLocked(listener)) {
                        started = new SubscribableListener<>();
                        prefetchInFlight = started;
                        prefetchCont = continuation;
                        loader = prefetch;
                    } else {
                        started = null;
                        prefetchCont = null;
                        loader = null;
                    }
                }
            }
        } catch (Exception e) {
            if (owned == false) {
                Releasables.close(result.planningReservation());
            }
            throw e;
        }
        closeCleanup(leftover, dropPrefetchOnDone, fanOutDone, listener);
        if (drop) {
            closeOnSkipAndSettle(closeOnSkip && storedFailure == null, listener, storedFailure);
            return;
        }
        Error fatalNotification = null;
        try {
            publishStatsFoldAfterCleanup(eofReached, listener);
            if (started != null) {
                startPrefetch(prefetchCont, started, loader);
            }
        } catch (Error err) {
            fatalNotification = err;
        }
        try {
            succeedRefill(listener);
        } catch (Error err) {
            if (fatalNotification == null) {
                fatalNotification = err;
            } else if (fatalNotification != err) {
                fatalNotification.addSuppressed(err);
            }
        }
        if (fatalNotification != null) {
            throw fatalNotification;
        }
    }

    private void closeCleanup(
        @Nullable Releasable leftover,
        boolean dropPrefetchOnDone,
        boolean fanOutDone,
        SubscribableListener<Void> listener
    ) {
        Throwable cleanupFailure = null;
        try {
            Releasables.close(leftover);
        } catch (Throwable t) {
            cleanupFailure = t;
        }
        if (dropPrefetchOnDone) {
            try {
                dropPrefetch();
            } catch (Throwable t) {
                if (cleanupFailure == null) {
                    cleanupFailure = t;
                } else if (cleanupFailure != t) {
                    cleanupFailure.addSuppressed(t);
                }
            }
        }
        if (fanOutDone) {
            try {
                closeFanOut(true);
            } catch (Throwable t) {
                if (cleanupFailure == null) {
                    cleanupFailure = t;
                } else if (cleanupFailure != t) {
                    cleanupFailure.addSuppressed(t);
                }
            }
        }
        if (cleanupFailure != null) {
            if (cleanupFailure instanceof Error err) {
                failRefill(listener, new RuntimeException(err));
                throw err;
            }
            if (cleanupFailure instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(cleanupFailure);
        }
    }

    private void loadRemoteAndAppend(BooleanSupplier isCancelled, SubscribableListener<Void> listener, RemoteSplitRefill loader) {
        if (isCancelled.getAsBoolean()) {
            failRefill(listener, new TaskCancelledException("cancelled"));
            return;
        }
        if (closed) {
            settleClosed(listener);
            return;
        }
        BooleanSupplier boundCancelled = () -> closed || isCancelled.getAsBoolean();
        try {
            loader.load(boundCancelled, ActionListener.wrap(batch -> finishRemoteAppend(batch, listener), e -> {
                if (shouldSettleClosedCancellation(isCancelled, e)) {
                    succeedRefill(listener);
                } else {
                    failRefill(listener, e);
                }
            }));
        } catch (Exception e) {
            if (shouldSettleClosedCancellation(isCancelled, e)) {
                succeedRefill(listener);
            } else {
                failRefill(listener, e);
            }
        }
    }

    private void finishRemoteAppend(RemoteBatch batch, SubscribableListener<Void> listener) {
        SplitThresholdSkip.SplitOrder order = this.splitOrder;
        SplitThresholdSkip.RankedSplit[] sortedPage = order != null && batch.splits().isEmpty() == false
            ? order.rankAndSort(batch.splits())
            : null;
        final Exception storedFailure;
        synchronized (lock) {
            if (inFlight == listener) {
                inFlight = null;
            }
            storedFailure = failure;
            if (closed == false && storedFailure == null) {
                if (batch.warnings().isEmpty() == false) {
                    pageWarnings.addAll(batch.warnings());
                }
                SplitThresholdSkip.SplitOrder lockedOrder = this.splitOrder;
                if (lockedOrder == null) {
                    for (ExternalSplit split : batch.splits()) {
                        pending.add(new QueuedSplit(split, null));
                        discovered++;
                    }
                } else if (batch.splits().isEmpty() == false) {
                    if (sortedPage == null || order != lockedOrder) {
                        sortedPage = lockedOrder.rankAndSort(batch.splits());
                    }
                    discovered += sortedPage.length;
                    if (rankedPending.isEmpty()) {
                        for (SplitThresholdSkip.RankedSplit entry : sortedPage) {
                            rankedPending.addLast(new RankedEntry(entry, null));
                        }
                    } else {
                        mergeRankedPendingLocked(lockedOrder, sortedPage, null);
                    }
                }
                if (batch.eof()) {
                    remoteExhausted = true;
                }
            }
        }
        settleRefillListener(listener, storedFailure);
    }

    private static void settleRefillListener(SubscribableListener<Void> listener, @Nullable Exception failure) {
        if (listener.isDone() == false) {
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse(null);
            }
        }
    }

    private boolean canStartPrefetchLocked() {
        return canStartPrefetchLocked(null);
    }

    private boolean canStartPrefetchLocked(@Nullable SubscribableListener<Void> finishingRefill) {
        return prefetchDropped == false
            && closed == false
            && skipPlan() == false
            && prefetch != null
            && continuation != null
            && prefetched == null
            && (strictResidency == false || activePageCountLocked() <= 2)
            && (inFlight == null || inFlight == finishingRefill || inFlight.isDone())
            && (prefetchInFlight == null || prefetchInFlight.isDone());
    }

    /**
     * After a refill of a non-final page, start LIST+filter of the next page. Not after
     * planning page 1: that would make {@code LIMIT 10} issue two LISTs. The prefetch slot
     * is claimed under the same lock as {@link #appendPage} so a concurrent refill cannot
     * LIST the same continuation.
     */
    private void startPrefetch(ListingContinuation cont, SubscribableListener<Void> started, Prefetch loader) {
        try {
            loader.load(cont, this::stopPrefetch, ActionListener.wrap(page -> {
                PrefetchedPage toDispose = null;
                boolean publish = false;
                try {
                    synchronized (lock) {
                        if (prefetchInFlight == started) {
                            prefetchInFlight = null;
                        }
                        if (prefetchDropped == false
                            && closed == false
                            && skipPlan() == false
                            && taskCancelled() == false
                            && failure == null) {
                            prefetched = withListedFrom(page, cont.resume());
                        } else {
                            toDispose = withListedFrom(page, cont.resume());
                            publish = prefetchDropped == false && closed == false && failure == null && taskCancelled() == false;
                        }
                    }
                    disposePrefetched(toDispose, publish);
                } finally {
                    started.onResponse(null);
                }
            }, e -> failPrefetch(started, e)));
        } catch (Exception e) {
            failPrefetch(started, e);
        }
    }

    private void failPrefetch(SubscribableListener<Void> started, Exception e) {
        synchronized (lock) {
            if (prefetchInFlight == started) {
                prefetchInFlight = null;
            }
        }
        if (prefetchDropped || closed || skipPlan() || ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null) {
            started.onResponse(null);
        } else {
            started.onFailure(e);
        }
    }

    private void failRefill(SubscribableListener<Void> listener, Exception e) {
        final SubscribableListener<Void> inflight;
        final SubscribableListener<Void> toWake;
        final List<Releasable> refunds;
        final Releasable cancel;
        final PrefetchedPage dropped;
        final Exception abortCause;
        synchronized (lock) {
            closed = true;
            eofCleanupPending = false;
            if (failure == null) {
                failure = e;
            }
            abortCause = failure;
            continuation = null;
            remoteExhausted = true;
            dropped = prefetched;
            prefetched = null;
            inflight = prefetchInFlight;
            prefetchInFlight = null;
            if (inFlight == listener) {
                inFlight = null;
            }
            toWake = deferredWaiter;
            deferredWaiter = null;
            refunds = takeAllPageLeasesLocked();
            cancel = prefetchCancel;
            prefetchCancel = null;
        }
        try {
            StorageRetryCancellation.closeAbortBestEffort(cancel);
        } finally {
            try {
                disposePrefetched(dropped, false);
            } finally {
                try {
                    Releasables.close(refunds);
                } finally {
                    try {
                        closeFanOut(true);
                    } finally {
                        try {
                            abortStatsFold(abortCause);
                        } finally {
                            try {
                                if (inflight != null && inflight.isDone() == false) {
                                    inflight.onFailure(e);
                                }
                            } finally {
                                try {
                                    if (listener.isDone() == false) {
                                        listener.onFailure(e);
                                    }
                                } finally {
                                    settleDeferredWaiter(toWake, e);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    private void succeedRefill(SubscribableListener<Void> listener) {
        SubscribableListener<Void> toWake;
        Exception wakeFailure;
        synchronized (lock) {
            if (inFlight == listener) {
                inFlight = null;
            }
            toWake = takeDeferredWaiterToWakeLocked();
            wakeFailure = failure;
        }
        try {
            if (listener.isDone() == false) {
                listener.onResponse(null);
            }
        } finally {
            settleDeferredWaiter(toWake, wakeFailure);
        }
    }

    @Nullable
    private PrefetchedPage detachAbandonedIfAbandonedLocked(SubscribableListener<Void> listener) {
        if ((prefetchDropped || skipPlan()) == false) {
            return NOT_ABANDONED;
        }
        PrefetchedPage abandoned = prefetched;
        prefetched = null;
        if (inFlight == listener) {
            inFlight = null;
        }
        return abandoned;
    }

    private void completeAbandoned(@Nullable PrefetchedPage abandoned, SubscribableListener<Void> listener) {
        try {
            disposePrefetched(abandoned, failure == null && taskCancelled() == false);
        } finally {
            closeOnSkipAndSettle(closed == false && skipPlan(), listener, null);
        }
    }

    private void closeOnSkipAndSettle(boolean closeOnSkip, SubscribableListener<Void> listener, @Nullable Exception failure) {
        try {
            if (closeOnSkip) {
                close();
            }
        } finally {
            settleClosed(listener, failure);
        }
    }

    private void handleAsyncRefillFailure(SubscribableListener<Void> listener, BooleanSupplier isCancelled, Exception e) {
        if (shouldSettleClosedCancellation(isCancelled, e)) {
            closeOnSkipAndSettle(closed == false && skipPlan(), listener, null);
            return;
        }
        failRefill(listener, e);
    }

    private boolean shouldSettleClosedCancellation(BooleanSupplier isCancelled, Throwable e) {
        final boolean stopped;
        if (lock == null) {
            stopped = false;
        } else {
            synchronized (lock) {
                stopped = (closed || skipPlan()) && failure == null;
            }
        }
        return stopped
            && taskCancelled() == false
            && isCancelled.getAsBoolean() == false
            && ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null;
    }

    private void disposePrefetched(@Nullable PrefetchedPage page, boolean publish) {
        if (page == null) {
            return;
        }
        try {
            if (publish) {
                try {
                    publishDroppedPrefetch(page);
                } catch (Exception e) {
                    logger.debug("failed to publish dropped prefetched page", e);
                }
            }
        } finally {
            closeListing(page);
        }
    }

    private static void closeListing(PrefetchedPage page) {
        if (page != null) {
            Releasables.close(page.listingReservation());
        }
    }

    private boolean skipPlan() {
        BooleanSupplier skip = skipPlan;
        return skip != null && skip.getAsBoolean();
    }

    private static boolean matchesContinuation(PrefetchedPage page, ListingContinuation cont) {
        return page != null && cont != null && Objects.equals(page.listedFrom(), cont.resume());
    }

    private static PrefetchedPage withListedFrom(PrefetchedPage page, ListingResume listedFrom) {
        if (page == null || Objects.equals(page.listedFrom(), listedFrom)) {
            return page;
        }
        return new PrefetchedPage(
            page.files(),
            page.resume(),
            page.warnings(),
            listedFrom,
            page.listingReservation(),
            page.prefixKey(),
            page.eof()
        );
    }

    void appendPageForTest(SplitDiscoveryResult result) {
        SplitThresholdSkip.SplitOrder order = this.splitOrder;
        SplitThresholdSkip.RankedSplit[] sortedPage = order != null && statsAccumulator == null && result.splits().isEmpty() == false
            ? order.rankAndSort(result.splits())
            : null;
        long[] preCoalesce = planningIo != null ? sumPreCoalesceSplits(result.splits()) : null;
        final Releasable leftover;
        final boolean eofReached;
        synchronized (lock) {
            leftover = appendPage(result, sortedPage, order, preCoalesce);
            eofReached = continuation == null;
            if (eofReached && statsFold != null) {
                eofCleanupPending = true;
            }
        }
        try {
            Releasables.close(leftover);
        } catch (Throwable t) {
            synchronized (lock) {
                eofCleanupPending = false;
            }
            abortStatsFold(t);
            throw t;
        }
        publishStatsFoldAfterCleanup(eofReached, SubscribableListener.newSucceeded(null));
    }

    private Releasable appendPage(
        SplitDiscoveryResult result,
        @Nullable SplitThresholdSkip.RankedSplit[] sortedPage,
        @Nullable SplitThresholdSkip.SplitOrder sortedOrder,
        @Nullable long[] preCoalesce
    ) {
        List<ExternalSplit> page = result.splits();
        pageWarnings.addAll(result.warnings());
        int pageFiles = result.fileSet() != null && result.fileSet().fileCount() > 0
            ? result.fileSet().fileCount()
            : (result.filesScanned() > 0 ? result.filesScanned() : fileCount(page));
        admittedFiles += pageFiles;
        ClassifiedPage classified = classifyPage(page, pageFiles, false);
        List<ExternalSplit> queueSplits = classified.queueSplits();
        int pageResidentFiles = classified.residentFiles();
        residentFiles += pageResidentFiles;
        if (planningIo != null) {
            planningIo.incRefillPages();
            if (preCoalesce != null) {
                planningIo.addRefillScanStats(result.filesScanned(), preCoalesce[0], preCoalesce[1]);
            }
        }
        PageLease lease = new PageLease(queueSplits.size(), pageResidentFiles, result.planningReservation());
        Releasable emptyRefund = null;
        if (queueSplits.isEmpty()) {
            emptyRefund = lease.takeRelease(this);
        } else {
            pageLeases.add(lease);
        }
        SplitThresholdSkip.SplitOrder order = this.splitOrder;
        if (order == null) {
            for (ExternalSplit split : queueSplits) {
                pending.add(new QueuedSplit(split, lease));
                discovered++;
            }
        } else if (queueSplits.isEmpty() == false) {
            if (sortedPage == null || sortedOrder != order) {
                sortedPage = order.rankAndSort(queueSplits);
            }
            discovered += sortedPage.length;
            if (rankedPending.isEmpty()) {
                for (SplitThresholdSkip.RankedSplit entry : sortedPage) {
                    rankedPending.addLast(new RankedEntry(entry, lease));
                }
            } else {
                mergeRankedPendingLocked(order, sortedPage, lease);
            }
        }
        if (result.resume() == null || continuation == null) {
            continuation = null;
        } else {
            continuation = continuation.withResume(result.resume());
        }
        return emptyRefund;
    }

    private ClassifiedPage classifyPage(List<ExternalSplit> splits, int pageFiles, boolean allowCoalesce) {
        List<String> affinityIds = this.affinityNodeIds;
        if (statsAccumulator != null) {
            List<ExternalSplit> unservable = new ArrayList<>();
            for (ExternalSplit split : splits) {
                if (statsAccumulator.tryFold(split) == false) {
                    unservable.add(split);
                }
            }
            List<ExternalSplit> queueSplits = coalesceForQueue(unservable, coalesceFloor, affinityIds);
            return new ClassifiedPage(queueSplits, fileCount(unservable));
        }
        List<ExternalSplit> queueSplits = allowCoalesce && hasCoalesced(splits) == false
            ? coalesceForQueue(splits, coalesceFloor, affinityIds)
            : splits;
        return new ClassifiedPage(queueSplits, pageFiles);
    }

    private record ClassifiedPage(List<ExternalSplit> queueSplits, int residentFiles) {}

    private static List<ExternalSplit> coalesceForQueue(List<ExternalSplit> splits, int floor, List<String> affinityNodeIds) {
        if (floor < 1 || SplitCoalescer.shouldCoalesce(splits.size()) == false) {
            return splits;
        }
        return SplitCoalescer.coalesce(splits, floor, affinityNodeIds);
    }

    private static boolean hasCoalesced(List<ExternalSplit> splits) {
        for (ExternalSplit split : splits) {
            if (split instanceof CoalescedSplit) {
                return true;
            }
        }
        return false;
    }

    private void mergeRankedPendingLocked(
        SplitThresholdSkip.SplitOrder order,
        SplitThresholdSkip.RankedSplit[] sortedPage,
        PageLease lease
    ) {
        ArrayDeque<RankedEntry> merged = new ArrayDeque<>(rankedPending.size() + sortedPage.length);
        int pageIdx = 0;
        while (rankedPending.isEmpty() == false && pageIdx < sortedPage.length) {
            RankedEntry head = rankedPending.peekFirst();
            SplitThresholdSkip.RankedSplit incoming = sortedPage[pageIdx];
            if (order.compareRanked(head.ranked(), incoming) <= 0) {
                merged.addLast(rankedPending.pollFirst());
            } else {
                merged.addLast(new RankedEntry(incoming, lease));
                pageIdx++;
            }
        }
        while (rankedPending.isEmpty() == false) {
            merged.addLast(rankedPending.pollFirst());
        }
        while (pageIdx < sortedPage.length) {
            merged.addLast(new RankedEntry(sortedPage[pageIdx++], lease));
        }
        rankedPending = merged;
    }

    private int pendingSizeLocked() {
        return rankedPending != null ? rankedPending.size() : pending.size();
    }

    private boolean pendingIsEmptyLocked() {
        return rankedPending != null ? rankedPending.isEmpty() : pending.isEmpty();
    }

    @Nullable
    private QueuedSplit pollPendingLocked() {
        if (rankedPending != null) {
            RankedEntry entry = rankedPending.poll();
            return entry == null ? null : new QueuedSplit(entry.ranked().split(), entry.lease());
        }
        return pending.poll();
    }

    /**
     * Warnings accumulated from appended pages since the last take. The producer
     * deposits them into {@link AsyncExternalSourceBuffer} so they reach the response.
     */
    public List<String> takePageWarnings() {
        if (lock == null) {
            return List.of();
        }
        synchronized (lock) {
            if (pageWarnings.isEmpty()) {
                return List.of();
            }
            List<String> warnings = List.copyOf(pageWarnings);
            pageWarnings.clear();
            return warnings;
        }
    }

    @Nullable
    public ExternalSplit nextSplit() {
        if (lock == null) {
            while (true) {
                int i = index.getAndIncrement();
                if (i >= splits.length) {
                    return null;
                }
                ExternalSplit split = splits[i];
                if (skipDominated(split) == false) {
                    return split;
                }
            }
        }
        ExternalSplit claimedSplit = null;
        boolean kick = false;
        boolean closeOnSkip = false;
        List<Releasable> refunds = null;
        SubscribableListener<Void> toWake;
        Exception wakeFailure;
        synchronized (lock) {
            while (true) {
                if (skipPlan() || (closed && failure == null)) {
                    closeOnSkip = closed == false;
                    break;
                }
                QueuedSplit polled = pollPendingLocked();
                if (polled == null) {
                    kick = shouldKickLowWaterLocked();
                    break;
                }
                refunds = collectRefund(refunds, onPolledLocked(polled));
                ExternalSplit split = polled.split();
                if (skipDominated(split)) {
                    continue;
                }
                claimed++;
                claimedSplit = split;
                kick = shouldKickLowWaterLocked(false);
                break;
            }
            toWake = takeDeferredWaiterToWakeLocked();
            wakeFailure = failure;
        }
        try {
            closeRefunds(refunds);
        } finally {
            settleDeferredWaiter(toWake, wakeFailure);
        }
        if (closeOnSkip) {
            close();
        } else if (kick) {
            refill(this::taskCancelled);
        }
        return claimedSplit;
    }

    void recordThresholdSkip() {
        skippedByThreshold.incrementAndGet();
    }

    private boolean skipDominated(ExternalSplit split) {
        Predicate<ExternalSplit> skip = thresholdSkip;
        if (skip == null || skip.test(split) == false) {
            return false;
        }
        skippedByThreshold.incrementAndGet();
        return true;
    }

    /**
     * Releases one split previously returned by {@link #nextSplit()} or {@link #nextSplits(int)}.
     * Continuation-path only; a lock-free queue is a no-op.
     */
    public void releaseClaim() {
        releaseClaims(1);
    }

    public void releaseClaims(int n) {
        if (lock == null || n <= 0) {
            return;
        }
        SubscribableListener<Void> toNotify = null;
        synchronized (lock) {
            if (claimed < n) {
                throw new IllegalStateException("releaseClaims(" + n + ") exceeds claimed=" + claimed);
            }
            claimed -= n;
            if (claimed == 0) {
                toNotify = noClaimedFuture;
                noClaimedFuture = null;
            }
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    /** Splits handed out and not yet released. Continuation-path only. */
    public int claimed() {
        if (lock == null) {
            return 0;
        }
        synchronized (lock) {
            return claimed;
        }
    }

    /**
     * Completes when every claimed split has been released. Already done when {@link #claimed()} is 0.
     */
    public SubscribableListener<Void> waitForNoClaimed() {
        if (lock == null) {
            return SubscribableListener.newSucceeded(null);
        }
        synchronized (lock) {
            if (claimed == 0) {
                return SubscribableListener.newSucceeded(null);
            }
            if (noClaimedFuture == null) {
                noClaimedFuture = new SubscribableListener<>();
            }
            return noClaimedFuture;
        }
    }

    public int totalSlices() {
        if (lock == null) {
            return splits.length;
        }
        synchronized (lock) {
            return discovered;
        }
    }

    /**
     * Returns the approximate number of splits not yet claimed. The value may be stale
     * under concurrent access but is accurate enough for batch-size heuristics.
     */
    public int remaining() {
        if (lock == null) {
            return Math.max(0, splits.length - index.get());
        }
        synchronized (lock) {
            return pendingSizeLocked();
        }
    }

    /**
     * Atomically claims up to {@code max} consecutive splits. Returns an empty list when
     * the queue is exhausted. The returned list may be smaller than {@code max} when
     * fewer splits remain.
     */
    public List<ExternalSplit> nextSplits(int max) {
        return nextSplits(max, true);
    }

    /**
     * Dequeues up to {@code max} consecutive splits for a coordinator broker without registering
     * local claims, because remote workers never call coordinator-side {@link #releaseClaims(int)}.
     * Page leases, {@link #residentFiles()}, and low-water refills still update identically to
     * {@link #nextSplits(int)}.
     */
    public List<ExternalSplit> nextSplitsForBroker(int max) {
        return nextSplits(max, false);
    }

    /**
     * Pulls up to {@code max} splits for a remote broker worker without registering coordinator-side
     * local claims, preferring splits matching {@code preferred} within the first {@code window}
     * pending entries. Every taken split flows through the same {@link #onPolledLocked} and
     * {@link #skipDominated} accounting as {@link #nextSplitsForBroker(int)}, so page leases,
     * {@link #residentFiles()}, and breaker reservations stay exact with no lookahead buffer.
     *
     * <p>Once the head entry has been bypassed {@code maxHeadSkips} times, the next pull takes the
     * head unconditionally so a slow or absent node cannot pin a page lease or stall strict-residency
     * refills. Strictly falls back to FIFO {@link #nextSplitsForBroker(int)} for the array path or
     * when {@code rankedPending != null} (TopN ranked pull) so best-first ordering is never perturbed.
     */
    public List<ExternalSplit> nextSplitsForBrokerPreferring(
        int max,
        @Nullable Predicate<ExternalSplit> preferred,
        int window,
        int maxHeadSkips
    ) {
        if (max <= 0) {
            return List.of();
        }
        if (lock == null || preferred == null || window <= 0) {
            return nextSplits(max, false);
        }
        boolean kick = false;
        boolean closeOnSkip = false;
        boolean delegateToFifo = false;
        List<ExternalSplit> taken;
        List<Releasable> refunds = null;
        SubscribableListener<Void> toWake;
        Exception wakeFailure;
        synchronized (lock) {
            if (skipPlan() || (closed && failure == null)) {
                closeOnSkip = closed == false;
                taken = List.of();
            } else if (rankedPending != null) {
                // Never perturb TopN best-first ordering or early threshold termination.
                delegateToFifo = true;
                taken = List.of();
            } else if (pending.isEmpty()) {
                headSkipEntry = null;
                headSkipCount = 0;
                kick = shouldKickLowWaterLocked();
                taken = List.of();
            } else {
                List<ExternalSplit> list = new ArrayList<>(Math.min(max, pending.size()));
                QueuedSplit currentHead = pending.peekFirst();
                if (currentHead != headSkipEntry) {
                    headSkipEntry = null;
                    headSkipCount = 0;
                }
                // Enforce head-of-line skip budget before scanning ahead.
                if (maxHeadSkips > 0 && currentHead == headSkipEntry && headSkipCount >= maxHeadSkips) {
                    QueuedSplit forced = pending.pollFirst();
                    headSkipEntry = null;
                    headSkipCount = 0;
                    refunds = collectRefund(refunds, onPolledLocked(forced));
                    if (skipDominated(forced.split()) == false) {
                        list.add(forced.split());
                    }
                }

                QueuedSplit origHead = pending.peekFirst();
                boolean scannedAhead = false;
                int scanLimit = Math.min(window, pending.size());
                int scanned = 0;
                if (list.size() < max && origHead != null) {
                    scannedAhead = true;
                    Iterator<QueuedSplit> it = pending.iterator();
                    while (it.hasNext() && scanned < scanLimit && list.size() < max) {
                        if (skipPlan() || (closed && failure == null)) {
                            closeOnSkip = closed == false;
                            break;
                        }
                        QueuedSplit entry = it.next();
                        scanned++;
                        if (preferred.test(entry.split())) {
                            it.remove();
                            if (entry == headSkipEntry) {
                                headSkipEntry = null;
                                headSkipCount = 0;
                            }
                            refunds = collectRefund(refunds, onPolledLocked(entry));
                            if (skipDominated(entry.split()) == false) {
                                list.add(entry.split());
                            }
                        }
                    }
                }

                // Fill any remaining slots FIFO from the head (work-stealing).
                while (list.size() < max && pending.isEmpty() == false && closeOnSkip == false) {
                    if (skipPlan() || (closed && failure == null)) {
                        closeOnSkip = closed == false;
                        break;
                    }
                    QueuedSplit polled = pending.pollFirst();
                    if (polled == headSkipEntry) {
                        headSkipEntry = null;
                        headSkipCount = 0;
                    }
                    refunds = collectRefund(refunds, onPolledLocked(polled));
                    if (skipDominated(polled.split()) == false) {
                        list.add(polled.split());
                    }
                }

                QueuedSplit remainingHead = pending.peekFirst();
                if (remainingHead == null) {
                    headSkipEntry = null;
                    headSkipCount = 0;
                } else if (scannedAhead && origHead != null && remainingHead == origHead && closeOnSkip == false) {
                    if (headSkipEntry == origHead) {
                        headSkipCount++;
                    } else {
                        headSkipEntry = origHead;
                        headSkipCount = 1;
                    }
                } else if (remainingHead != headSkipEntry) {
                    headSkipEntry = null;
                    headSkipCount = 0;
                }

                taken = List.copyOf(list);
                if (closeOnSkip == false) {
                    kick = shouldKickLowWaterLocked(list.isEmpty());
                }
            }
            toWake = delegateToFifo ? null : takeDeferredWaiterToWakeLocked();
            wakeFailure = failure;
        }
        if (delegateToFifo) {
            return nextSplits(max, false);
        }
        try {
            closeRefunds(refunds);
        } finally {
            settleDeferredWaiter(toWake, wakeFailure);
        }
        if (closeOnSkip) {
            close();
        } else if (kick) {
            refill(this::taskCancelled);
        }
        return taken;
    }

    private List<ExternalSplit> nextSplits(int max, boolean registerLocalClaim) {
        if (max <= 0) {
            return List.of();
        }
        if (lock == null) {
            List<ExternalSplit> taken = new ArrayList<>(max);
            while (taken.size() < max) {
                int i = index.getAndIncrement();
                if (i >= splits.length) {
                    break;
                }
                ExternalSplit split = splits[i];
                if (skipDominated(split) == false) {
                    taken.add(split);
                }
            }
            return List.copyOf(taken);
        }
        boolean kick = false;
        boolean closeOnSkip = false;
        List<ExternalSplit> taken;
        List<Releasable> refunds = null;
        SubscribableListener<Void> toWake;
        Exception wakeFailure;
        synchronized (lock) {
            if (skipPlan() || (closed && failure == null)) {
                closeOnSkip = closed == false;
                taken = List.of();
            } else if (pendingIsEmptyLocked()) {
                kick = shouldKickLowWaterLocked();
                taken = List.of();
            } else {
                List<ExternalSplit> list = new ArrayList<>(Math.min(max, pendingSizeLocked()));
                while (list.size() < max && pendingIsEmptyLocked() == false) {
                    if (skipPlan() || (closed && failure == null)) {
                        closeOnSkip = closed == false;
                        break;
                    }
                    QueuedSplit polled = pollPendingLocked();
                    refunds = collectRefund(refunds, onPolledLocked(polled));
                    ExternalSplit split = polled.split();
                    if (skipDominated(split) == false) {
                        list.add(split);
                    }
                }
                if (registerLocalClaim) {
                    claimed += list.size();
                }
                taken = List.copyOf(list);
                if (closeOnSkip == false) {
                    kick = shouldKickLowWaterLocked(list.isEmpty());
                }
            }
            toWake = takeDeferredWaiterToWakeLocked();
            wakeFailure = failure;
        }
        try {
            closeRefunds(refunds);
        } finally {
            settleDeferredWaiter(toWake, wakeFailure);
        }
        if (closeOnSkip) {
            close();
        } else if (kick) {
            refill(this::taskCancelled);
        }
        return taken;
    }

    private boolean shouldKickLowWaterLocked(boolean queueWasEmpty) {
        if (queueWasEmpty == false
            && fanOut instanceof FileSplitProvider.SlotListingCoordinator coordinator
            && coordinator.isHoldingSpeculativeForPageOne()) {
            return false;
        }
        return shouldKickLowWaterLocked();
    }

    private boolean shouldKickLowWaterLocked() {
        return closed == false
            && skipPlan() == false
            && lowWater > 0
            && (continuation != null || hasRemoteRefillLocked())
            && pendingSizeLocked() <= lowWater
            && shouldDeferRefillLocked(prefetched) == false
            && (inFlight == null || inFlight.isDone());
    }

    private Releasable onPolledLocked(QueuedSplit polled) {
        PageLease lease = polled.lease();
        if (lease == null) {
            return null;
        }
        Releasable refund = lease.onPolled(this, fileCount(polled.split()));
        if (lease.remaining == 0 && pageLeases != null) {
            pageLeases.remove(lease);
        }
        return refund;
    }

    private List<Releasable> takeAllPageLeasesLocked() {
        if (pageLeases == null) {
            return List.of();
        }
        List<Releasable> refunds = new ArrayList<>(pageLeases.size());
        for (PageLease lease : pageLeases) {
            Releasable refund = lease.takeRelease(this);
            if (refund != null) {
                refunds.add(refund);
            }
        }
        pageLeases.clear();
        residentFiles = 0;
        return refunds;
    }

    private static List<Releasable> collectRefund(List<Releasable> refunds, Releasable refund) {
        if (refund == null) {
            return refunds;
        }
        if (refunds == null) {
            refunds = new ArrayList<>(1);
        }
        refunds.add(refund);
        return refunds;
    }

    private static void closeRefunds(@Nullable List<Releasable> refunds) {
        if (refunds != null) {
            Releasables.close(refunds);
        }
    }

    private static int fileCount(List<ExternalSplit> splits) {
        Set<String> paths = new HashSet<>();
        for (ExternalSplit split : splits) {
            collectFilePaths(split, paths);
        }
        return paths.size();
    }

    private static int fileCount(ExternalSplit split) {
        Set<String> paths = new HashSet<>();
        collectFilePaths(split, paths);
        return Math.max(1, paths.size());
    }

    private static void collectFilePaths(ExternalSplit split, Set<String> paths) {
        if (split instanceof CoalescedSplit coalesced) {
            for (ExternalSplit child : coalesced.children()) {
                collectFilePaths(child, paths);
            }
        } else if (split instanceof FileSplit file) {
            paths.add(file.path().toString());
        } else {
            paths.add(split.getClass().getName() + '@' + System.identityHashCode(split));
        }
    }

    private record QueuedSplit(ExternalSplit split, @Nullable PageLease lease) {}

    private record RankedEntry(SplitThresholdSkip.RankedSplit ranked, @Nullable PageLease lease) {}

    private static long[] sumPreCoalesceSplits(List<ExternalSplit> splits) {
        long[] totals = new long[2];
        for (ExternalSplit split : splits) {
            accumulatePreCoalesceSplit(split, totals);
        }
        return totals;
    }

    private static void accumulatePreCoalesceSplit(ExternalSplit split, long[] totals) {
        if (split instanceof CoalescedSplit coalesced) {
            for (ExternalSplit child : coalesced.children()) {
                accumulatePreCoalesceSplit(child, totals);
            }
        } else {
            totals[0]++;
            long sizeInBytes = split.estimatedSizeInBytes();
            if (sizeInBytes > 0) {
                totals[1] = totals[1] > Long.MAX_VALUE - sizeInBytes ? Long.MAX_VALUE : totals[1] + sizeInBytes;
            }
        }
    }

    /**
     * Tracks a single LIST page's planning reservation across its queued splits. When paged stats
     * folding consumes an entire page, no lease is queued and the caller refunds the reservation
     * immediately; on a mixed page, the page-granular lease stays held until the last unservable
     * split is claimed (bounded in flight by the prefetch/low-water window).
     */
    private static final class PageLease {
        int remaining;
        int files;
        final Releasable reservation;
        boolean released;

        PageLease(int remaining, int files, @Nullable Releasable reservation) {
            this.remaining = remaining;
            this.files = Math.max(0, files);
            this.reservation = reservation == null ? () -> {} : reservation;
        }

        Releasable onPolled(ExternalSliceQueue queue, int splitFiles) {
            if (remaining > 0) {
                remaining--;
            }
            int delta = Math.min(files, Math.max(0, splitFiles));
            files -= delta;
            queue.residentFiles = Math.max(0, queue.residentFiles - delta);
            if (remaining == 0) {
                return takeRelease(queue);
            }
            return null;
        }

        Releasable takeRelease(ExternalSliceQueue queue) {
            if (released) {
                return null;
            }
            released = true;
            queue.residentFiles = Math.max(0, queue.residentFiles - files);
            files = 0;
            return reservation;
        }
    }
}
