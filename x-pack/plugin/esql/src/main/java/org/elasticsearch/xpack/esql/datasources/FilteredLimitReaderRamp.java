/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.Predicate;

/**
 * Shared filtered-LIMIT reader ramp used by the file and connector source factories, for a LIMIT
 * observed above an unpushed filter and, in the file factory, a LIMIT pushed behind a pushed filter.
 * Starts one producer (or, for the pushed case, the producers the same LIMIT would start without the
 * filter, see {@link #setInitialCap}), then doubles the cap when a unit EOFs or after
 * {@link #PROGRESS_PAGES} driver-processed pages while the LIMIT still has remaining rows. Pages are
 * the progress signal rather than elapsed time because I/O latency is too noisy to pick a stable
 * delay. Two widening points in a row that accept no new limiter hits start every parked producer
 * instead. A hit resets that count, so a limit that is filling still doubles, and
 * {@code remaining == 0} still skips the parked producers without raising the cap.
 * <p>
 * {@link #PROGRESS_PAGES} is provisional. Measure K=1/4/16 with a local uncommitted override of
 * this constant (never a committed sysprop or pragma), pin the smallest K that keeps a dense
 * first page at cap 1, then drop this note.
 * <p>
 * Page-progress start/skip lists are dispatched on the factory executor. If that executor
 * drops the task without throwing (node shutdown), parked producers strand. Same as the
 * existing producer submit path.
 */
final class FilteredLimitReaderRamp<T> {

    static final int PROGRESS_PAGES = 4;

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
    /** Active limiter size. Read only at a widening point, under {@link #lock}. */
    private final IntSupplier limit;
    /** Active limiter remaining. Read only at a widening point, under {@link #lock}. */
    private final IntSupplier remaining;
    /**
     * True when the producer charges the limiter before unit EOF (a pushed LIMIT). An observed
     * limiter is charged only after the driver polls, so unread buffer pages are not a miss.
     */
    private final BooleanSupplier chargedAtSource;
    /**
     * True when some driver has polled a positive page and not yet run the poll hook. An observed
     * limiter is not charged until that hook. Read only at a widening point, under {@link #lock}.
     */
    private final BooleanSupplier unchargedPoll;
    private int running;
    private int cap = AsyncExternalSourceOperatorFactory.FILTERED_LIMIT_READER_RAMP;
    private int pagesSinceRamp;
    private int progressPages = PROGRESS_PAGES;
    /** Consecutive counted widening points that did not reduce {@link #remaining}. */
    private int emptyWaves;
    /** {@code remaining} at the previous counted point. {@code -1} until the first one. */
    private int remainingAtWave = -1;
    private final ArrayDeque<T> parked = new ArrayDeque<>();
    private volatile boolean hasParked;

    FilteredLimitReaderRamp(
        BooleanSupplier noFurther,
        Predicate<T> dropUnit,
        IntSupplier limit,
        IntSupplier remaining,
        BooleanSupplier chargedAtSource,
        BooleanSupplier unchargedPoll
    ) {
        this.noFurther = Objects.requireNonNull(noFurther, "noFurther");
        this.dropUnit = Objects.requireNonNull(dropUnit, "dropUnit");
        this.limit = Objects.requireNonNull(limit, "limit");
        this.remaining = Objects.requireNonNull(remaining, "remaining");
        this.chargedAtSource = Objects.requireNonNull(chargedAtSource, "chargedAtSource");
        this.unchargedPoll = Objects.requireNonNull(unchargedPoll, "unchargedPoll");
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
     * counted misses. {@code pagesStillBuffered} with an observed limiter is not a miss: those pages
     * can still fill the limiter.
     */
    Drain<T> onUnitEof(boolean pagesStillBuffered) {
        List<T> toStart = new ArrayList<>();
        List<T> toSkip = new ArrayList<>();
        synchronized (lock) {
            if (noFurther.getAsBoolean()) {
                drainLocked(toStart, toSkip);
            } else if (observedPollNotYetCharged()) {
                // The polled page can still be the hit. Do not double and do not count a miss.
            } else if (pagesStillBuffered && chargedAtSource.getAsBoolean() == false) {
                doubleCapAndDrainLocked(toStart, toSkip);
            } else {
                widenLocked(toStart, toSkip);
            }
        }
        return new Drain<>(toStart, toSkip);
    }

    /** Doubles the cap without consulting the limiter. Tests use this; production EOF goes through {@link #onUnitEof}. */
    Drain<T> doubleCap() {
        List<T> toStart = new ArrayList<>();
        List<T> toSkip = new ArrayList<>();
        synchronized (lock) {
            if (noFurther.getAsBoolean()) {
                drainLocked(toStart, toSkip);
            } else {
                doubleCapAndDrainLocked(toStart, toSkip);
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

    /** Caller holds {@link #lock}. An observed limiter with a polled-but-unnotified page is not a sample yet. */
    private boolean observedPollNotYetCharged() {
        return chargedAtSource.getAsBoolean() == false && unchargedPoll.getAsBoolean();
    }

    /** Caller holds {@link #lock}. {@code noFurther} is already false. */
    private void widenLocked(List<T> toStart, List<T> toSkip) {
        if (emptyWaveAndShouldRelease()) {
            releaseAllLocked(toStart, toSkip);
        } else {
            doubleCapAndDrainLocked(toStart, toSkip);
        }
    }

    /**
     * Caller holds {@link #lock}. A wave that reduces remaining is not empty. No meaningful limit
     * (unset, or {@link Integer#MAX_VALUE}) is not empty either: those callers only double.
     */
    private boolean emptyWaveAndShouldRelease() {
        int limitNow = limit.getAsInt();
        int remainingNow = remaining.getAsInt();
        if (limitNow <= 0 || limitNow == Integer.MAX_VALUE) {
            return false;
        }
        if (remainingAtWave < 0) {
            remainingAtWave = limitNow;
        }
        if (remainingNow < remainingAtWave) {
            emptyWaves = 0;
            remainingAtWave = remainingNow;
            return false;
        }
        remainingAtWave = remainingNow;
        emptyWaves++;
        return emptyWaves >= EMPTY_WAVES_BEFORE_RELEASE;
    }

    private void releaseAllLocked(List<T> toStart, List<T> toSkip) {
        pagesSinceRamp = 0;
        emptyWaves = 0;
        cap = Integer.MAX_VALUE;
        drainLocked(toStart, toSkip);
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
