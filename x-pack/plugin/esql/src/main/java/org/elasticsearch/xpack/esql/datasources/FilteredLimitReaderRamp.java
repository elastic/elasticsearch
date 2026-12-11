/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.operator.Limiter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Shared filtered-LIMIT reader ramp used by the file and connector source factories, for a LIMIT
 * observed above an unpushed filter and, in the file factory, a LIMIT pushed behind a pushed filter.
 * Starts one producer (or, for the pushed case, the producers the same LIMIT would start without the
 * filter, see {@link #setInitialCap}), then doubles the cap when a unit EOFs or after
 * {@code progressPages} processed pages while the LIMIT still has remaining rows. Pages are
 * the progress signal rather than elapsed time because I/O latency is too noisy to pick a stable
 * delay. Two widening points in a row that accept no new limiter hits start every parked producer
 * instead. A hit resets that count, so a limit that is filling still doubles, and
 * {@code remaining == 0} still skips the parked producers without raising the cap.
 * <p>
 * A miss is judged on the limiter and, at unit EOF, on that producer's unread pages and on any
 * driver's polled but uncharged page.
 * Unread pages in sibling buffers, or a polled page held above LimitOperator by sink backpressure, can
 * still count as a miss. That costs extra reads, never extra rows: the limiter stops them once full.
 * <p>
 * One interval is {@link #PROGRESS_ROWS} rows, counted in pages of the reader's batch
 * ({@link #progressPagesForBatch}), and never more than {@link #PROGRESS_PAGES} pages.
 * A 4,096-row page widens after one, a 1,000-row page waits four, and a smaller batch stays at
 * four instead of stretching those rows across more pages. Callers that do not know the batch
 * keep {@link #PROGRESS_PAGES}.
 * <p>
 * Page-progress start/skip lists are dispatched on the factory executor. If that executor
 * drops the task without throwing (node shutdown), parked producers strand. Same as the
 * existing producer submit path.
 */
final class FilteredLimitReaderRamp<T> {

    /**
     * Pages between widenings when the caller does not know the batch, and the most pages a known
     * batch waits. Four, matching {@link #progressPagesForBatch} on a 1,000-row page.
     */
    static final int PROGRESS_PAGES = 4;

    /**
     * Rows one reader may emit between widenings. Four pages of the 1,000-row pages this interval
     * was chosen for.
     */
    static final int PROGRESS_ROWS = 4 * 1_000;

    /**
     * Pages per widening interval for a reader that emits {@code batchRows} per page. At least one
     * page, so a batch larger than {@link #PROGRESS_ROWS} still widens on the next page. At most
     * {@link #PROGRESS_PAGES}, so a smaller batch does not wait more pages than a 1,000-row one.
     */
    static int progressPagesForBatch(int batchRows) {
        if (batchRows < 1) {
            throw new IllegalArgumentException("filtered limit ramp batch must be at least 1 row, got: " + batchRows);
        }
        return Math.min(PROGRESS_PAGES, Math.ceilDiv(PROGRESS_ROWS, batchRows));
    }

    /**
     * Widening points that accept no new hits before every parked producer starts. One miss still
     * doubles, so a single unread page cannot open the rest of the splits.
     */
    static final int EMPTY_WAVES_BEFORE_RELEASE = 2;

    enum Submit {
        START,
        PARK,
        SKIP
    }

    record Drain<T>(List<T> toStart, List<T> toSkip) {
        boolean isEmpty() {
            return toStart.isEmpty() && toSkip.isEmpty();
        }
    }

    @SuppressWarnings("rawtypes")
    private static final Drain EMPTY = new Drain<>(List.of(), List.of());

    private final Object lock = new Object();
    private final BooleanSupplier noFurther;
    private final Predicate<T> dropUnit;
    /** Active limiter, read at a widening point. Null or unbounded never releases. */
    private final Supplier<Limiter> limiter;
    private int running;
    private int cap = AsyncExternalSourceOperatorFactory.FILTERED_LIMIT_READER_RAMP;
    private int pagesSinceRamp;
    private int progressPages = PROGRESS_PAGES;
    /** Consecutive counted widening points that did not reduce the limiter's remaining. */
    private int emptyWaves;
    /** {@code remaining} at the previous counted point. {@code -1} until the first one. */
    private int remainingAtWave = -1;
    private final ArrayDeque<T> parked = new ArrayDeque<>();
    private volatile boolean hasParked;

    FilteredLimitReaderRamp(BooleanSupplier noFurther, Predicate<T> dropUnit, Supplier<Limiter> limiter) {
        this.noFurther = Objects.requireNonNull(noFurther, "noFurther");
        this.dropUnit = Objects.requireNonNull(dropUnit, "dropUnit");
        this.limiter = Objects.requireNonNull(limiter, "limiter");
    }

    /** Sets the starting cap. Must be called before any producer is submitted. */
    void setInitialCap(int initialCap) {
        if (initialCap < 1) {
            throw new IllegalArgumentException("filtered limit ramp initial cap must be at least 1, got: " + initialCap);
        }
        synchronized (lock) {
            this.cap = initialCap;
        }
    }

    void setProgressPages(int pages) {
        if (pages < 1) {
            throw new IllegalArgumentException("filtered limit ramp progress pages must be at least 1, got: " + pages);
        }
        synchronized (lock) {
            this.progressPages = pages;
        }
    }

    int cap() {
        synchronized (lock) {
            return cap;
        }
    }

    int parkedCount() {
        synchronized (lock) {
            return parked.size();
        }
    }

    Submit submit(T item, boolean skipNow) {
        synchronized (lock) {
            if (skipNow) {
                return Submit.SKIP;
            }
            if (running < cap) {
                running++;
                return Submit.START;
            }
            parked.add(item);
            hasParked = true;
            return Submit.PARK;
        }
    }

    Drain<T> onProducerFinished() {
        List<T> toStart = new ArrayList<>();
        List<T> toSkip = new ArrayList<>();
        synchronized (lock) {
            running--;
            drainLocked(toStart, toSkip);
        }
        return new Drain<>(toStart, toSkip);
    }

    /**
     * Unit EOF. Doubles, or releases every parked producer after {@link #EMPTY_WAVES_BEFORE_RELEASE}
     * counted misses. {@code unchargedPages}: pages the limiter has not seen yet can still fill it, so
     * this EOF only doubles and is not counted.
     */
    Drain<T> onUnitEof(boolean unchargedPages) {
        List<T> toStart = new ArrayList<>();
        List<T> toSkip = new ArrayList<>();
        synchronized (lock) {
            if (noFurther.getAsBoolean()) {
                drainLocked(toStart, toSkip);
            } else if (unchargedPages) {
                doubleCapAndDrainLocked(toStart, toSkip);
            } else {
                widenLocked(toStart, toSkip);
            }
        }
        return new Drain<>(toStart, toSkip);
    }

    Drain<T> onProcessedPage() {
        if (hasParked == false) {
            return emptyDrain();
        }
        synchronized (lock) {
            if (parked.isEmpty()) {
                hasParked = false;
                return emptyDrain();
            }
            if (noFurther.getAsBoolean()) {
                List<T> toStart = new ArrayList<>();
                List<T> toSkip = new ArrayList<>();
                drainLocked(toStart, toSkip);
                return new Drain<>(toStart, toSkip);
            }
            pagesSinceRamp++;
            if (pagesSinceRamp < progressPages) {
                return emptyDrain();
            }
            List<T> toStart = new ArrayList<>();
            List<T> toSkip = new ArrayList<>();
            widenLocked(toStart, toSkip);
            return new Drain<>(toStart, toSkip);
        }
    }

    /** Caller holds {@link #lock}. {@code noFurther} is already false. */
    private void widenLocked(List<T> toStart, List<T> toSkip) {
        if (countWaveAndShouldRelease()) {
            cap = Integer.MAX_VALUE;
            drainLocked(toStart, toSkip);
        } else {
            doubleCapAndDrainLocked(toStart, toSkip);
        }
    }

    /**
     * Caller holds {@link #lock}. A wave that reduces remaining is a hit and resets the count. No limiter,
     * or an unbounded one, never counts: those callers only double.
     */
    private boolean countWaveAndShouldRelease() {
        Limiter active = limiter.get();
        if (active == null || active.limit() == Integer.MAX_VALUE) {
            return false;
        }
        int remainingNow = active.remaining();
        boolean hit = remainingNow < (remainingAtWave < 0 ? active.limit() : remainingAtWave);
        remainingAtWave = remainingNow;
        emptyWaves = hit ? 0 : emptyWaves + 1;
        return emptyWaves >= EMPTY_WAVES_BEFORE_RELEASE;
    }

    private void doubleCapAndDrainLocked(List<T> toStart, List<T> toSkip) {
        pagesSinceRamp = 0;
        if (cap < Integer.MAX_VALUE / 2) {
            cap *= 2;
        } else {
            cap = Integer.MAX_VALUE;
        }
        drainLocked(toStart, toSkip);
    }

    private void drainLocked(List<T> toStart, List<T> toSkip) {
        if (noFurther.getAsBoolean()) {
            while (parked.isEmpty() == false) {
                toSkip.add(parked.poll());
            }
            hasParked = false;
            return;
        }
        while (running < cap && parked.isEmpty() == false) {
            T item = parked.poll();
            if (dropUnit.test(item) || noFurther.getAsBoolean()) {
                toSkip.add(item);
                continue;
            }
            running++;
            toStart.add(item);
        }
        hasParked = parked.isEmpty() == false;
    }

    @SuppressWarnings("unchecked")
    private static <T> Drain<T> emptyDrain() {
        return EMPTY;
    }
}
