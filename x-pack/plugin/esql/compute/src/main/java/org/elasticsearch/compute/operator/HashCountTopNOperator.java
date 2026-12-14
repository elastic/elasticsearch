/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code STATS COUNT(*) BY bytes_ref_field | SORT count DESC | LIMIT n}, counted by hash instead of by value, for the first (partial)
 * aggregation of a data node.
 * <p>
 *     The regular aggregation keeps a group, with its bytes, for every distinct value, which is most of its cost when there are millions
 *     of them and only the {@code n} largest counts are wanted. This operator hashes every value to 64 bits and counts hashes.
 * </p>
 * <p>
 *     It is only right if it sees <strong>every</strong> row of the query, because the {@code n}-th largest count cannot be known from a
 *     part of the rows: one shard, on one node, which the caller makes sure of. All the drivers of the data node share one {@link Shared}
 *     (it lives in the {@link Factory}), because the rows of a value are spread over the drivers and only the sum of its counts says if
 *     it is in the top {@code n}.
 * </p>
 * <ol>
 *     <li>Sample. Each driver keeps its first pages, up to {@link #SAMPLE_ROWS} rows, and counts the hash of each row in a sketch (one
 *         counter per cell, a cell is shared by many values so it only over counts). When every driver has its sample, the last
 *         decides: with no values counted a lot, or when the input is small or sits in a few drivers, it is cheaper and
 *         always right to run the regular aggregation (the {@code fallback}, given the kept pages and then the rest of the input).</li>
 *     <li>Pass 1, per driver, per row: hash the bytes, count the hash in the sketch, remember the hash. A value counted a lot in this
 *         driver is copied, so that it can be named later.</li>
 *     <li>Barrier: the sketches are added. The first threshold {@code T} is half of the {@code n}-th largest cell.</li>
 *     <li>A round, per driver: scan the remembered hashes and count exactly those whose cell reaches {@code T}. Barrier: the last driver
 *         adds the exact counts. Every value whose count is at least {@code T} has a cell at least {@code T}, so if the {@code n}-th
 *         exact count reaches {@code T} the top {@code n} is proven. If not, {@code T} is halved and the round runs again, down to
 *         {@code T = 1} which counts every hash exactly.</li>
 *     <li>The last driver of the proving round names the winners and emits them as partial {@code COUNT} groups.</li>
 * </ol>
 * Naming. A driver copies a value once its own cell reaches {@link #CAPTURE_AT}. A value with {@code CAPTURE_AT * drivers} rows has
 * at least {@code CAPTURE_AT} in one driver, so it was copied. That is why the sample decision asks for the {@code n}-th largest cell to
 * be that large: then the winners are all copied. If a winner was not copied anyway the query fails, it does not return a wrong result.
 * <p>
 *     Known limit: two different values with the same 64 bit hash are counted as one. It is detected only when both are copied, and then
 *     the query fails. The odds that any two of {@code d} distinct values collide are about {@code d^2 / 2^65}.
 * </p>
 */
public final class HashCountTopNOperator implements Operator {
    private static final Logger logger = LogManager.getLogger(HashCountTopNOperator.class);

    static final int SKETCH_CELLS = 1 << 20;
    /** A driver copies a value once its own cell reaches this. */
    static final int CAPTURE_AT = 64;
    /** Rows a driver reads before it takes part in the decision to count by hash or not. */
    static final int SAMPLE_ROWS = 1 << 16;
    /** Most candidates one driver counts in a round. */
    static final int MAX_LOCAL_CANDIDATES = 1 << 22;

    private static final String BREAKER_LABEL = "hash_count_top_n";
    /** Rough size of an entry of a {@link HashMap} with a {@code Long} key and a {@code long[1]} value, or with a byte[] value. */
    private static final long MAP_ENTRY_BYTES = 96;

    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    public static final class Factory implements OperatorFactory {
        private final int channel;
        private final int topN;
        private final OperatorFactory fallback;
        private final Shared shared = new Shared();

        /**
         * @param channel the channel of the {@code BYTES_REF} to count by
         * @param topN how many of the largest counts to keep
         * @param fallback the regular aggregation, which runs instead when counting by hash does not pay
         */
        public Factory(int channel, int topN, OperatorFactory fallback) {
            if (topN < 1) {
                throw new IllegalArgumentException("topN must be positive but was [" + topN + "]");
            }
            this.channel = channel;
            this.topN = topN;
            this.fallback = fallback;
        }

        @Override
        public Operator get(DriverContext driverContext) {
            // All drivers are created before any of them runs.
            HashCountTopNOperator op = new HashCountTopNOperator(driverContext, channel, topN, fallback, shared);
            shared.drivers.add(op);
            shared.registered.incrementAndGet();
            return op;
        }

        @Override
        public String describe() {
            return "HashCountTopNOperator[channel=" + channel + ", topN=" + topN + "]";
        }
    }

    /** One pass over the remembered hashes with one threshold. */
    private static final class Round {
        final int index;
        final int threshold;
        final long startNanos = System.nanoTime();
        final AtomicInteger arrived = new AtomicInteger();
        final SubscribableListener<Void> complete = new SubscribableListener<>();
        volatile Round next;
        volatile boolean proven;
        volatile RuntimeException failure;

        Round(int index, int threshold) {
            this.index = index;
            this.threshold = threshold;
        }
    }

    private static final class Shared {
        final List<HashCountTopNOperator> drivers = new CopyOnWriteArrayList<>();
        final AtomicInteger registered = new AtomicInteger();

        final AtomicInteger sampled = new AtomicInteger();
        /** How many of the drivers arrived at the sample because their input ended. */
        final AtomicInteger sampleEnded = new AtomicInteger();
        final SubscribableListener<Void> sampleDecided = new SubscribableListener<>();
        volatile boolean regularAggregation;

        final AtomicInteger sketched = new AtomicInteger();
        final SubscribableListener<Void> sketchesMerged = new SubscribableListener<>();
        volatile Round firstRound;

        // Guarded by this.
        int[] sketch;
        final Map<Long, byte[]> names = new HashMap<>();
        Map<Long, long[]> exact = new HashMap<>();
        long nullCount;
        /** Set when a driver closed before the counting was over: the others must not wait for it. */
        volatile RuntimeException aborted;

        synchronized void abort(RuntimeException e) {
            if (aborted != null) {
                return;
            }
            aborted = e;
            fail(sampleDecided, e);
            fail(sketchesMerged, e);
            for (Round r = firstRound; r != null; r = r.next) {
                fail(r.complete, e);
            }
        }

        private static void fail(SubscribableListener<Void> listener, RuntimeException e) {
            if (listener.isDone() == false) {
                listener.onFailure(e);
            }
        }
    }

    private final BlockFactory blockFactory;
    private final CircuitBreaker breaker;
    private final int channel;
    private final int topN;
    private final OperatorFactory fallbackFactory;
    private final DriverContext driverContext;
    private final Shared shared;
    /** The regular aggregation, once the sample showed that counting by hash does not pay. */
    private Operator fallback;
    private boolean sampleArrived;
    private boolean sampleSettled;
    private boolean finishRequested;
    /** What this driver asked the breaker for. */
    private long reserved;

    /** Allocated by the first row, so that a driver without input does not pay for it. */
    private int[] sketch;
    private long[] hashes = new long[0];
    private int rows;
    private long nullCount;
    /** Copies of values counted a lot in this driver, by hash: an open addressing table, no boxing in the per row path. */
    private long[] capturedKeys;
    private byte[][] capturedValues;
    private int capturedSize;
    /** The pages of the sample, until every driver has read it. */
    private final List<Page> retained = new ArrayList<>();
    /** The pages of the sample that the regular aggregation has yet to take: it takes a page when it asks for input. */
    private final ArrayDeque<Page> pending = new ArrayDeque<>();
    private boolean fallbackFinished;

    private enum Stage {
        INPUT,
        WAIT_SKETCHES,
        COUNT,
        WAIT_ROUND,
        DONE
    }

    private Stage stage = Stage.INPUT;
    private Round round;
    private Page output;

    HashCountTopNOperator(DriverContext driverContext, int channel, int topN, OperatorFactory fallbackFactory, Shared shared) {
        this.driverContext = driverContext;
        this.fallbackFactory = fallbackFactory;
        this.blockFactory = driverContext.blockFactory();
        this.breaker = blockFactory.breaker();
        this.channel = channel;
        this.topN = topN;
        this.shared = shared;
    }

    /** Complete the listener unless a driver aborted the counting, which completed it. */
    private static void succeed(SubscribableListener<Void> listener) {
        if (listener.isDone() == false) {
            listener.onResponse(null);
        }
    }

    private void reserve(long bytes) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
        reserved += bytes;
    }

    private void release(long bytes) {
        breaker.addWithoutBreaking(-bytes);
        reserved -= bytes;
    }

    private void checkNotAborted() {
        RuntimeException aborted = shared.aborted;
        if (aborted != null) {
            throw aborted;
        }
    }

    @Override
    public boolean needsInput() {
        checkNotAborted();
        settleSample();
        if (fallback != null) {
            feedFallback();
            return pending.isEmpty() && finishRequested == false && fallback.needsInput();
        }
        if (sampleArrived && sampleSettled == false) {
            return false; // wait for the others to read their sample
        }
        return stage == Stage.INPUT && finishRequested == false;
    }

    /** Once every driver has read its sample: act on the decision. */
    private void settleSample() {
        if (sampleArrived == false || sampleSettled || shared.sampleDecided.isDone() == false) {
            return;
        }
        checkNotAborted();
        sampleSettled = true;
        if (shared.regularAggregation) {
            dropCountingState();
            fallback = fallbackFactory.get(driverContext);
            pending.addAll(retained);
            retained.clear();
            feedFallback();
        } else {
            // Only the hashes, and the copies of the frequent values, are needed from here on
            for (Page page : retained) {
                page.releaseBlocks();
            }
            retained.clear();
            if (finishRequested) {
                beginCounting();
            }
        }
    }

    /** Give the regular aggregation the pages of the sample, as many as it takes now, and finish it once it has them all. */
    private void feedFallback() {
        while (pending.isEmpty() == false && fallback.needsInput()) {
            fallback.addInput(pending.poll()); // takes the page
        }
        if (pending.isEmpty() && finishRequested && fallbackFinished == false) {
            fallbackFinished = true;
            fallback.finish();
        }
    }

    /** The memory of counting by hash, once it is known that the regular aggregation runs. */
    private void dropCountingState() {
        long bytes = hashes.length * (long) Long.BYTES;
        hashes = null;
        if (sketch != null) {
            bytes += SKETCH_CELLS * (long) Integer.BYTES;
            sketch = null;
        }
        if (capturedKeys != null) {
            bytes += capturedKeys.length * (Long.BYTES + 8L);
            for (byte[] value : capturedValues) {
                if (value != null) {
                    bytes += value.length + 16L;
                }
            }
            capturedKeys = null;
            capturedValues = null;
        }
        release(bytes);
    }

    /**
     * This driver has read its sample, or all it has. The last driver to arrive decides. Counting by hash needs most of the drivers to
     * have more than a sample of rows: if not, the input is small or sits in a few slices, and then the fixed cost of the sketches
     * (allocating, adding and scanning a million cells per driver) is more than counting it the regular way, so it does not even add
     * them. And it needs skew: the {@code n}-th largest cell has to be so large that each of the top {@code n} values was copied by a
     * driver, see {@link #CAPTURE_AT}.
     */
    private void arriveAtSample() {
        if (sampleArrived) {
            return;
        }
        sampleArrived = true;
        if (finishRequested) {
            shared.sampleEnded.incrementAndGet();
        }
        if (shared.sampled.incrementAndGet() != shared.registered.get()) {
            return;
        }
        // Every driver has arrived and none reads input until the decision is made, so the sketches are stable
        try {
            int registered = shared.registered.get();
            boolean few = (registered - shared.sampleEnded.get()) * 2 < registered;
            int nthLargest = 0;
            if (few == false) {
                long bytes = SKETCH_CELLS * (long) Integer.BYTES;
                reserve(bytes);
                try {
                    int[] merged = new int[SKETCH_CELLS];
                    for (HashCountTopNOperator driver : shared.drivers) {
                        int[] other = driver.sketch;
                        if (other == null) {
                            continue;
                        }
                        for (int i = 0; i < merged.length; i++) {
                            merged[i] += other[i];
                        }
                    }
                    nthLargest = nthLargest(merged);
                } finally {
                    release(bytes);
                }
            }
            shared.regularAggregation = few || nthLargest < CAPTURE_AT * registered;
            logger.debug(
                "hash count sample: [{}] is the [{}]th largest cell, [{}] of [{}] drivers read more than the sample: {}",
                nthLargest,
                topN,
                registered - shared.sampleEnded.get(),
                registered,
                shared.regularAggregation ? "regular aggregation" : "counting by hash"
            );
            succeed(shared.sampleDecided);
        } catch (RuntimeException e) {
            shared.abort(e);
            throw e;
        }
    }

    /** The {@link #topN}-th largest of {@code cells}. */
    private int nthLargest(int[] cells) {
        int[] top = new int[topN]; // ascending
        for (int c : cells) {
            if (c > top[0]) {
                top[0] = c;
                for (int i = 0; i + 1 < topN && top[i] > top[i + 1]; i++) {
                    int t = top[i];
                    top[i] = top[i + 1];
                    top[i + 1] = t;
                }
            }
        }
        return top[0];
    }

    @Override
    public void addInput(Page page) {
        if (fallback != null) {
            fallback.addInput(page);
            return;
        }
        boolean keep = false;
        try {
            BytesRefBlock block = page.getBlock(channel);
            BytesRef scratch = new BytesRef();
            int positions = block.getPositionCount();
            if (sampleArrived == false) {
                retained.add(page);
                keep = true;
            }
            if (sketch == null) {
                reserve(SKETCH_CELLS * (long) Integer.BYTES);
                sketch = new int[SKETCH_CELLS];
            }
            final int[] sketch = this.sketch;
            for (int p = 0; p < positions; p++) {
                if (block.isNull(p)) {
                    nullCount++;
                    continue;
                }
                int first = block.getFirstValueIndex(p);
                for (int i = 0, valueCount = block.getValueCount(p); i < valueCount; i++) {
                    BytesRef ref = block.getBytesRef(first + i, scratch);
                    long h = hash(ref.bytes, ref.offset, ref.length);
                    if (rows == hashes.length) {
                        ensureHashes(rows + 1);
                    }
                    hashes[rows++] = h;
                    int cell = (int) (h >>> 40) & (SKETCH_CELLS - 1);
                    if (++sketch[cell] >= CAPTURE_AT) {
                        capture(h, ref);
                    }
                }
            }
        } finally {
            if (keep == false) {
                page.releaseBlocks();
            }
        }
        if (sampleArrived == false && rows >= SAMPLE_ROWS) {
            arriveAtSample();
        }
    }

    /** Room for at least {@code needed} hashes. */
    private void ensureHashes(int needed) {
        if (needed <= hashes.length) {
            return;
        }
        int newLength = (int) Math.min(Math.max(needed, Math.max(8 * 1024, hashes.length * 2L)), Integer.MAX_VALUE - 8);
        reserve((newLength - hashes.length) * (long) Long.BYTES);
        hashes = Arrays.copyOf(hashes, newLength);
    }

    /** Copy the value, if this driver has not yet. A different value with the same hash is a collision, see the class comment. */
    private void capture(long h, BytesRef ref) {
        if (capturedKeys == null) {
            allocateCaptured(1 << 10);
        } else if (capturedSize * 2 >= capturedKeys.length) {
            growCaptured();
        }
        int mask = capturedKeys.length - 1;
        int slot = (int) (h ^ (h >>> 32)) & mask;
        while (capturedValues[slot] != null) {
            if (capturedKeys[slot] == h) {
                byte[] copy = capturedValues[slot];
                if (Arrays.equals(copy, 0, copy.length, ref.bytes, ref.offset, ref.offset + ref.length) == false) {
                    throw collision(h);
                }
                return;
            }
            slot = (slot + 1) & mask;
        }
        reserve(ref.length + 16L);
        capturedSize++;
        capturedKeys[slot] = h;
        capturedValues[slot] = Arrays.copyOfRange(ref.bytes, ref.offset, ref.offset + ref.length);
    }

    private void allocateCaptured(int capacity) {
        reserve(capacity * (Long.BYTES + 8L));
        capturedKeys = new long[capacity];
        capturedValues = new byte[capacity][];
    }

    private void growCaptured() {
        long[] oldKeys = capturedKeys;
        byte[][] oldValues = capturedValues;
        allocateCaptured(oldKeys.length * 2);
        int mask = capturedKeys.length - 1;
        for (int i = 0; i < oldKeys.length; i++) {
            if (oldValues[i] != null) {
                int slot = (int) (oldKeys[i] ^ (oldKeys[i] >>> 32)) & mask;
                while (capturedValues[slot] != null) {
                    slot = (slot + 1) & mask;
                }
                capturedKeys[slot] = oldKeys[i];
                capturedValues[slot] = oldValues[i];
            }
        }
        release(oldKeys.length * (Long.BYTES + 8L));
    }

    private static IllegalStateException collision(long hash) {
        return new IllegalStateException("two different values have the same 64 bit hash [" + hash + "]");
    }

    @Override
    public void finish() {
        if (finishRequested) {
            return;
        }
        finishRequested = true;
        if (fallback != null) {
            feedFallback();
            return;
        }
        arriveAtSample();
        settleSample(); // acts if every driver already read its sample
        if (fallback == null && sampleSettled) {
            beginCounting();
        }
    }

    /** All input is in: add the sketch to the shared one, the last driver sets the first threshold. */
    private void beginCounting() {
        if (stage != Stage.INPUT) {
            return;
        }
        stage = Stage.WAIT_SKETCHES;
        try {
            synchronized (shared) {
                if (shared.sketch == null) {
                    reserve(SKETCH_CELLS * (long) Integer.BYTES);
                    shared.sketch = new int[SKETCH_CELLS];
                }
                if (sketch != null) {
                    int[] merged = shared.sketch;
                    for (int i = 0; i < merged.length; i++) {
                        merged[i] += sketch[i];
                    }
                }
                if (capturedKeys != null) {
                    for (int i = 0; i < capturedKeys.length; i++) {
                        byte[] value = capturedValues[i];
                        if (value != null) {
                            byte[] existing = shared.names.putIfAbsent(capturedKeys[i], value);
                            if (existing == null) {
                                reserve(MAP_ENTRY_BYTES);
                            } else if (Arrays.equals(existing, value) == false) {
                                throw collision(capturedKeys[i]);
                            }
                        }
                    }
                }
                shared.nullCount += nullCount;
            }
            if (shared.sketched.incrementAndGet() == shared.registered.get()) {
                int threshold = Math.max(1, nthLargest(shared.sketch) / 2); // half of the n-th largest cell
                shared.firstRound = new Round(0, threshold);
                succeed(shared.sketchesMerged);
            }
        } catch (RuntimeException e) {
            shared.abort(e);
            throw e;
        }
    }

    @Override
    public IsBlockedResult isBlocked() {
        if (fallback != null) {
            return fallback.isBlocked();
        }
        if (sampleArrived && sampleSettled == false && shared.sampleDecided.isDone() == false) {
            return new IsBlockedResult(shared.sampleDecided, "waiting for the other drivers to read their sample");
        }
        if (stage == Stage.WAIT_SKETCHES && shared.sketchesMerged.isDone() == false) {
            return new IsBlockedResult(shared.sketchesMerged, "waiting for the sketches");
        }
        if (stage == Stage.WAIT_ROUND && round.complete.isDone() == false) {
            return new IsBlockedResult(round.complete, "waiting for the other drivers to count");
        }
        return NOT_BLOCKED;
    }

    @Override
    public boolean isFinished() {
        if (fallback != null) {
            return fallback.isFinished();
        }
        return stage == Stage.DONE && output == null;
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        if (fallback != null) {
            return pending.isEmpty() == false || fallback.canProduceMoreDataWithoutExtraInput();
        }
        return stage != Stage.INPUT && isFinished() == false;
    }

    @Override
    public Page getOutput() {
        checkNotAborted();
        settleSample();
        if (fallback != null) {
            feedFallback();
            return fallback.getOutput();
        }
        while (true) {
            switch (stage) {
                case INPUT -> {
                    return null;
                }
                case WAIT_SKETCHES -> {
                    if (shared.sketchesMerged.isDone() == false) {
                        return null;
                    }
                    checkNotAborted();
                    round = shared.firstRound;
                    stage = Stage.COUNT;
                }
                case COUNT -> {
                    boolean last = countAndArrive();
                    if (last) {
                        endRound();
                    }
                    stage = Stage.WAIT_ROUND;
                }
                case WAIT_ROUND -> {
                    if (round.complete.isDone() == false) {
                        return null;
                    }
                    checkNotAborted();
                    if (round.failure != null) {
                        throw round.failure;
                    }
                    if (round.proven) {
                        stage = Stage.DONE;
                    } else {
                        round = round.next;
                        stage = Stage.COUNT;
                    }
                }
                case DONE -> {
                    Page result = output;
                    output = null;
                    return result;
                }
            }
        }
    }

    /** Count the candidates of the round, add them to the shared counts. True if this is the last driver of the round. */
    private boolean countAndArrive() {
        final int threshold = round.threshold;
        final int[] merged = shared.sketch; // read only from here on
        final int mask = SKETCH_CELLS - 1;
        int capacity = 1 << 12;
        long tableBytes = capacity * (Long.BYTES + (long) Integer.BYTES);
        reserve(tableBytes);
        long[] keys = new long[capacity];
        int[] counts = new int[capacity];
        int size = 0;
        try {
            for (int r = 0; r < rows; r++) {
                long h = hashes[r];
                if (merged[(int) (h >>> 40) & mask] < threshold) {
                    continue;
                }
                int slot = (int) (h ^ (h >>> 32)) & (capacity - 1);
                while (counts[slot] != 0 && keys[slot] != h) {
                    slot = (slot + 1) & (capacity - 1);
                }
                if (counts[slot] == 0) {
                    if (size + 1 > capacity / 2) {
                        if (size + 1 > MAX_LOCAL_CANDIDATES) {
                            round.failure = new IllegalStateException(
                                "round [" + round.index + "] threshold [" + threshold + "]: too many candidates to count by hash"
                            );
                            break;
                        }
                        int newCapacity = capacity * 2;
                        long newBytes = newCapacity * (Long.BYTES + (long) Integer.BYTES);
                        reserve(newBytes);
                        long[] newKeys = new long[newCapacity];
                        int[] newCounts = new int[newCapacity];
                        for (int i = 0; i < capacity; i++) {
                            if (counts[i] != 0) {
                                int s = (int) (keys[i] ^ (keys[i] >>> 32)) & (newCapacity - 1);
                                while (newCounts[s] != 0) {
                                    s = (s + 1) & (newCapacity - 1);
                                }
                                newKeys[s] = keys[i];
                                newCounts[s] = counts[i];
                            }
                        }
                        release(tableBytes);
                        tableBytes = newBytes;
                        keys = newKeys;
                        counts = newCounts;
                        capacity = newCapacity;
                        slot = (int) (h ^ (h >>> 32)) & (capacity - 1);
                        while (counts[slot] != 0) {
                            slot = (slot + 1) & (capacity - 1);
                        }
                    }
                    keys[slot] = h;
                    size++;
                }
                counts[slot]++;
            }
            synchronized (shared) {
                if (round.failure == null) {
                    reserve(size * MAP_ENTRY_BYTES); // an upper bound: other drivers may have counted some of these
                    for (int i = 0; i < capacity; i++) {
                        if (counts[i] != 0) {
                            shared.exact.computeIfAbsent(keys[i], k -> new long[1])[0] += counts[i];
                        }
                    }
                }
            }
        } catch (RuntimeException e) {
            shared.abort(e);
            throw e;
        } finally {
            release(tableBytes);
        }
        return round.arrived.incrementAndGet() == shared.registered.get();
    }

    /** The last driver of a round decides whether the top n is proven and, if so, builds the result. */
    private void endRound() {
        try {
            if (round.failure == null) {
                List<Map.Entry<Long, long[]>> entries = new ArrayList<>(shared.exact.entrySet());
                entries.sort((a, b) -> Long.compare(b.getValue()[0], a.getValue()[0]));
                int n = Math.min(topN, entries.size());
                long nth = n == topN ? entries.get(topN - 1).getValue()[0] : -1;
                boolean proven = round.threshold <= 1 || (n == topN && nth >= round.threshold);
                logger.debug(
                    "hash count round [{}] threshold [{}] candidates [{}] nth [{}] proven [{}] took [{}ms]",
                    round.index,
                    round.threshold,
                    entries.size(),
                    nth,
                    proven,
                    (System.nanoTime() - round.startNanos) / 1_000_000
                );
                if (proven) {
                    output = result(entries, n);
                    round.proven = true;
                } else {
                    shared.exact = new HashMap<>();
                    round.next = new Round(round.index + 1, round.threshold / 2);
                }
            }
        } catch (RuntimeException e) {
            round.failure = e;
        } finally {
            succeed(round.complete);
        }
    }

    private Page result(List<Map.Entry<Long, long[]>> entries, int n) {
        int rowsOut = n + (shared.nullCount > 0 ? 1 : 0);
        if (rowsOut == 0) {
            return null;
        }
        Block keys = null;
        Block counts = null;
        Block seen = null;
        boolean success = false;
        try {
            try (
                BytesRefBlock.Builder k = blockFactory.newBytesRefBlockBuilder(rowsOut);
                LongBlock.Builder c = blockFactory.newLongBlockBuilder(rowsOut)
            ) {
                if (shared.nullCount > 0) {
                    k.appendNull();
                    c.appendLong(shared.nullCount);
                }
                for (int i = 0; i < n; i++) {
                    byte[] name = shared.names.get(entries.get(i).getKey());
                    if (name == null) {
                        // Not expected: the sample decision only counts by hash when every top value was copied
                        throw new IllegalStateException("no driver copied the value of a top count");
                    }
                    k.appendBytesRef(new BytesRef(name));
                    c.appendLong(entries.get(i).getValue()[0]);
                }
                keys = k.build();
                counts = c.build();
            }
            seen = blockFactory.newConstantBooleanBlockWith(true, rowsOut);
            success = true;
            return new Page(keys, counts, seen);
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(keys, counts, seen);
            }
        }
    }

    @Override
    public void close() {
        try {
            if (fallback == null && stage != Stage.DONE) {
                // Cancelled or failed before the counting was over: the other drivers wait for this one
                shared.abort(new IllegalStateException("a driver closed before the hash count finished"));
            }
            if (output != null) {
                output.releaseBlocks();
                output = null;
            }
            for (Page page : retained) {
                if (page != null) {
                    page.releaseBlocks();
                }
            }
            retained.clear();
            for (Page page : pending) {
                page.releaseBlocks();
            }
            pending.clear();
            if (fallback != null) {
                fallback.close();
            }
        } finally {
            hashes = null;
            sketch = null;
            capturedKeys = null;
            capturedValues = null;
            if (reserved != 0) {
                breaker.addWithoutBreaking(-reserved);
                reserved = 0;
            }
        }
    }

    /** Whether this operator counts by hash, which it does until the sample says to run the regular aggregation. For tests. */
    boolean countedByHash() {
        return fallback == null;
    }

    @Override
    public String toString() {
        return "HashCountTopNOperator[channel=" + channel + ", topN=" + topN + "]";
    }

    private static long mix(long h) {
        h ^= h >>> 32;
        h *= 0x9E3779B97F4A7C15L;
        h ^= h >>> 29;
        h *= 0xBF58476D1CE4E5B9L;
        return h ^ (h >>> 32);
    }

    /** 64 bit hash of {@code bytes[offset, offset + length)}, 8 bytes at a time. */
    static long hash(byte[] bytes, int offset, int length) {
        long h = 0x2545F4914F6CDD1DL ^ length;
        int i = 0;
        for (; i + 8 <= length; i += 8) {
            h = (h ^ (long) LONG.get(bytes, offset + i)) * 0x9FB21C651E98DF25L;
            h ^= h >>> 29;
        }
        if (i < length) {
            long tail = 0;
            int rest = length - i;
            if (offset + i + 8 <= bytes.length) {
                tail = (long) LONG.get(bytes, offset + i) & (-1L >>> (64 - 8 * rest));
            } else {
                for (int j = 0; j < rest; j++) {
                    tail |= (bytes[offset + i + j] & 0xffL) << (8 * j);
                }
            }
            h = (h ^ tail) * 0x9FB21C651E98DF25L;
            h ^= h >>> 29;
        }
        return mix(h);
    }
}
