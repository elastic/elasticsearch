/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
$if(long)$
import org.elasticsearch.compute.data.IntVector;
$endif$
import org.elasticsearch.compute.data.$Type$Block;
$if(int)$
import org.elasticsearch.compute.data.$Type$Vector;
$endif$
$if(boolean||double||float)$
import org.elasticsearch.compute.data.IntVector;
$endif$
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * Aggregator state for an array of $type$s. It is created in a mode where it
 * won't track the {@code groupId}s that are sent to it and it is the
 * responsibility of the caller to only fetch values for {@code groupId}s
 * that it has sent using the {@code selected} parameter when building the
 * results. This is fine when there are no {@code null} values in the input
 * data. But once there are null values in the input data it is
 * <strong>much</strong> more convenient to only send non-null values and
 * the tracking built into the grouping code can't track that. In that case
 * call {@link #enableGroupIdTracking} to transition the state into a mode
 * where it'll track which {@code groupIds} have been written.
 * <p>
 * This class is generated. Edit {@code X-ArrayState.java.st} instead.
 * </p>
 */
final class $Type$ArrayState extends AbstractArrayState implements GroupingAggregatorState {
$if(boolean)$
    private static final int WORDS_PER_PAGE = PageCacheRecycler.PAGE_SIZE_IN_BYTES / Long.BYTES;
    static final int PAGE_SIZE = WORDS_PER_PAGE * Long.SIZE;
$else$
    static final int PAGE_SIZE = PageCacheRecycler.PAGE_SIZE_IN_BYTES / $BYTES$;
$endif$
    private static final int PAGE_SHIFT = Integer.numberOfTrailingZeros(PAGE_SIZE);
    private static final int PAGE_MASK = PAGE_SIZE - 1;
    private static final int INITIAL_SIZE = 256;

    private final $type$ init;
    private final CircuitBreaker breaker;
    private long usedBytes;
    private int capacity;
$if(boolean)$
    private long[][] pages;

    $Type$ArrayState(BigArrays bigArrays, CircuitBreaker breaker, $type$ init) {
        super(bigArrays);
        this.breaker = breaker;
        this.init = init;
        reserveBytes(bytesUsedByPagesArray(1) + bytesUsedByPage(INITIAL_SIZE / Long.SIZE));
        this.pages = new long[1][INITIAL_SIZE / Long.SIZE];
        this.capacity = INITIAL_SIZE;
        if (init) {
            Arrays.fill(pages[0], -1L);
        }
    }

    $type$ get(int groupId) {
        return (pages[groupId >>> PAGE_SHIFT][(groupId & PAGE_MASK) >>> 6] & (1L << groupId)) != 0;
    }

    void set(int groupId, $type$ value) {
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
        final long[] page = pages[groupId >>> PAGE_SHIFT];
        final int word = (groupId & PAGE_MASK) >>> 6;
        if (value) {
            page[word] |= 1L << groupId;
        } else {
            page[word] &= ~(1L << groupId);
        }
        trackGroupId(groupId);
    }

$else$
    private $type$[][] pages;

    $Type$ArrayState(BigArrays bigArrays, CircuitBreaker breaker, $type$ init) {
        super(bigArrays);
        this.breaker = breaker;
        this.init = init;
        reserveBytes(bytesUsedByPagesArray(1) + bytesUsedByPage(INITIAL_SIZE));
        this.pages = new $type$[1][INITIAL_SIZE];
        this.capacity = INITIAL_SIZE;
        if (init != 0) {
            Arrays.fill(pages[0], init);
        }
    }

    $type$ get(int groupId) {
$if(long)$
        if (carPages != null) {
            leaveRangeOnly();
        }
$endif$
        return pages[groupId >>> PAGE_SHIFT][groupId & PAGE_MASK];
    }

    void set(int groupId, $type$ value) {
$if(long)$
        leaveRangeOnly();
$endif$
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
        pages[groupId >>> PAGE_SHIFT][groupId & PAGE_MASK] = value;
        trackGroupId(groupId);
    }
$endif$

$if(double)$
    $type$ getOrDefault(int groupId) {
        return groupId < capacity ? get(groupId) : init;
    }

    void increment(int groupId, $type$ value) {
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
        pages[groupId >>> PAGE_SHIFT][groupId & PAGE_MASK] += value;
        trackGroupId(groupId);
    }

$endif$
$if(long)$
    void addExact(int groupId, $type$ value) {
        leaveRangeOnly();
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
        final $type$[] page = pages[groupId >>> PAGE_SHIFT];
        final int index = groupId & PAGE_MASK;
        page[index] = Math.addExact(page[index], value);
        trackGroupId(groupId);
    }

    /**
     * While {@link #rangeOnly} is set, the groups {@code [0, rangeEnd)} were each written exactly once, by
     * {@link #addExactRange}, and {@link #rangeBits} holds the bits their values use. A partition splitter can then
     * choose its packing without scanning the values.
     */
    private boolean rangeOnly = true;
    private int rangeEnd;
    private long rangeBits;

    private static final int CAR_SHIFT = 14;
    private static final int CAR_SIZE = 1 << CAR_SHIFT;
    private static final int CAR_MASK = CAR_SIZE - 1;
    /**
     * While {@link #rangeOnly} is set the appended values are kept here, in arrival order, and not in {@link #pages}:
     * a value is the whole state of its group, and a partition splitter reads them in order.
     */
    private int[][] carPages;
    private long carBytes;

    private void appendToCar(IntVector values, int offset, int length) {
        final int end = rangeEnd + length;
        final int pagesNeeded = (end + CAR_MASK) >>> CAR_SHIFT;
        int[][] car = carPages;
        final int pagesBefore = car == null ? 0 : (rangeEnd + CAR_MASK) >>> CAR_SHIFT;
        if (car == null || car.length < pagesNeeded) {
            car = carPages = car == null ? new int[Math.max(8, pagesNeeded)][] : Arrays.copyOf(car, Math.max(pagesNeeded, car.length * 2));
        }
        for (int p = pagesBefore; p < pagesNeeded; p++) {
            final long bytes = (long) CAR_SIZE * Integer.BYTES;
            reserveBytes(bytes);
            carBytes += bytes;
            car[p] = new int[CAR_SIZE];
        }
        long bits = rangeBits;
        int id = rangeEnd;
        int position = offset;
        while (id < end) {
            final int[] page = car[id >>> CAR_SHIFT];
            final int index = id & CAR_MASK;
            final int n = Math.min(end - id, CAR_SIZE - index);
            for (int i = 0; i < n; i++) {
                final int v = values.getInt(position + i);
                page[index + i] = v;
                bits |= v ^ (v >> (Integer.SIZE - 1));
            }
            id += n;
            position += n;
        }
        rangeBits = bits;
        rangeEnd = end;
    }

    /** Ends the append-only state, moving the appended values into the pages. */
    private void leaveRangeOnly() {
        if (rangeOnly == false) {
            return;
        }
        rangeOnly = false;
        final int[][] car = carPages;
        if (car == null) {
            return;
        }
        carPages = null;
        final int end = rangeEnd;
        ensureCapacity(end);
        for (int id = 0; id < end; id++) {
            pages[id >>> PAGE_SHIFT][id & PAGE_MASK] += car[id >>> CAR_SHIFT][id & CAR_MASK];
        }
        releaseBytes(carBytes);
        carBytes = 0;
    }

    /**
     * Adds {@code length} values, starting at {@code offset}, to a run of consecutive group ids starting at {@code firstGroupId}.
     */
    void addExactRange(int firstGroupId, IntVector values, int offset, int length) {
        if (length == 0) {
            return;
        }
        if (rangeOnly && init == 0 && firstGroupId == rangeEnd) {
            appendToCar(values, offset, length);
            trackGroupIds(firstGroupId, firstGroupId + length);
            return;
        }
        leaveRangeOnly();
        ensureCapacity(firstGroupId + length);
        int groupId = firstGroupId;
        int valuesPosition = offset;
        int remaining = length;
        while (remaining > 0) {
            final long[] page = pages[groupId >>> PAGE_SHIFT];
            final int index = groupId & PAGE_MASK;
            final int n = Math.min(remaining, page.length - index);
            for (int i = 0; i < n; i++) {
                page[index + i] = Math.addExact(page[index + i], values.getInt(valuesPosition + i));
            }
            groupId += n;
            valuesPosition += n;
            remaining -= n;
        }
        trackGroupIds(firstGroupId, firstGroupId + length);
    }
$endif$

    void min(int groupId, $type$ value) {
$if(long)$
        leaveRangeOnly();
$endif$
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
$if(boolean)$
        if (value == false) {
            pages[groupId >>> PAGE_SHIFT][(groupId & PAGE_MASK) >>> 6] &= ~(1L << groupId);
        }
$else$
        final $type$[] page = pages[groupId >>> PAGE_SHIFT];
        final int index = groupId & PAGE_MASK;
        page[index] = Math.min(page[index], value);
$endif$
        trackGroupId(groupId);
    }

    void max(int groupId, $type$ value) {
$if(long)$
        leaveRangeOnly();
$endif$
        if (groupId >= capacity) {
            grow(groupId + 1);
        }
$if(boolean)$
        if (value) {
            pages[groupId >>> PAGE_SHIFT][(groupId & PAGE_MASK) >>> 6] |= 1L << groupId;
        }
$else$
        final $type$[] page = pages[groupId >>> PAGE_SHIFT];
        final int index = groupId & PAGE_MASK;
        page[index] = Math.max(page[index], value);
$endif$
        trackGroupId(groupId);
    }

    Block toValuesBlock(org.elasticsearch.compute.data.IntVector selected, DriverContext driverContext) {
$if(long)$
        leaveRangeOnly();
$endif$
        if (false == trackingGroupIds()) {
            try (var builder = driverContext.blockFactory().new$Type$VectorFixedBuilder(selected.getPositionCount())) {
                for (int i = 0; i < selected.getPositionCount(); i++) {
                    builder.append$Type$(i, get(selected.getInt(i)));
                }
                return builder.build().asBlock();
            }
        }
        try ($Type$Block.Builder builder = driverContext.blockFactory().new$Type$BlockBuilder(selected.getPositionCount())) {
            for (int i = 0; i < selected.getPositionCount(); i++) {
                int group = selected.getInt(i);
                if (hasValue(group)) {
                    builder.append$Type$(get(group));
                } else {
                    builder.appendNull();
                }
            }
            return builder.build();
        }
    }

    void ensureCapacity(int minSize) {
        if (minSize > capacity) {
            grow(minSize);
        }
    }

    private void grow(int minSize) {
        if (capacity < PAGE_SIZE) {
$if(boolean)$
            final int oldLength = capacity / Long.SIZE;
            final int newLength = Math.min(WORDS_PER_PAGE, ArrayUtil.oversize(Math.ceilDiv(minSize, Long.SIZE), Long.BYTES));
$else$
            final int oldLength = capacity;
            final int newLength = Math.min(PAGE_SIZE, ArrayUtil.oversize(minSize, $BYTES$));
$endif$
            reserveBytes(bytesUsedByPage(newLength));
            pages[0] = Arrays.copyOf(pages[0], newLength);
            releaseBytes(bytesUsedByPage(oldLength));
$if(boolean)$
            if (init) {
                Arrays.fill(pages[0], oldLength, newLength, -1L);
            }
            capacity = newLength * Long.SIZE;
$else$
            if (init != 0) {
                Arrays.fill(pages[0], oldLength, newLength, init);
            }
            capacity = newLength;
$endif$
            if (minSize <= capacity) {
                return;
            }
        }
        final int pageIndex = (minSize - 1) >>> PAGE_SHIFT;
        if (pageIndex >= pages.length) {
            final int newLength = ArrayUtil.oversize(pageIndex + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserveBytes(bytesUsedByPagesArray(newLength));
            final int oldLength = pages.length;
            pages = Arrays.copyOf(pages, newLength);
            releaseBytes(bytesUsedByPagesArray(oldLength));
        }
        if (minSize == capacity + 1) {
            pages[pageIndex] = newPage();
            capacity += PAGE_SIZE;
            return;
        }
        for (int p = capacity >>> PAGE_SHIFT; p <= pageIndex; p++) {
            assert pages[p] == null;
            pages[p] = newPage();
        }
        capacity = (pageIndex + 1) * PAGE_SIZE;
    }

$if(boolean)$
    private long[] newPage() {
        reserveBytes(bytesUsedByPage(WORDS_PER_PAGE));
        final long[] page = new long[WORDS_PER_PAGE];
        if (init) {
            Arrays.fill(page, -1L);
        }
        return page;
    }

$else$
    private $type$[] newPage() {
        reserveBytes(bytesUsedByPage(PAGE_SIZE));
        final $type$[] page = new $type$[PAGE_SIZE];
        if (init != 0) {
            Arrays.fill(page, init);
        }
        return page;
    }
$endif$

    /** Extracts an intermediate view of the contents of this state.  */
    @Override
    public void toIntermediate(
        Block[] blocks,
        int offset,
        IntVector selected,
        org.elasticsearch.compute.operator.DriverContext driverContext
    ) {
        assert blocks.length >= offset + 2;
$if(long)$
        leaveRangeOnly();
$endif$
        boolean allHaveValue = true;
        try (
            var valuesBuilder = driverContext.blockFactory().new$Type$VectorFixedBuilder(selected.getPositionCount());
            var hasValueBuilder = driverContext.blockFactory().newBooleanVectorFixedBuilder(selected.getPositionCount())
        ) {
            for (int i = 0; i < selected.getPositionCount(); i++) {
                int group = selected.getInt(i);
                if (group < capacity && hasValue(group)) {
                    valuesBuilder.append$Type$(i, get(group));
                    hasValueBuilder.appendBoolean(i, true);
                } else {
                    allHaveValue = false;
                    valuesBuilder.append$Type$(i, $if(boolean)$false$else$0$endif$);
                    hasValueBuilder.appendBoolean(i, false);
                }
            }
            blocks[offset + 0] = valuesBuilder.build().asBlock();
            if (allHaveValue) {
                // switch to a constant block to reduce memory usage and allow fast checks
                blocks[offset + 1] = driverContext.blockFactory().newConstantBooleanBlockWith(true, selected.getPositionCount());
            } else {
                blocks[offset + 1] = hasValueBuilder.build().asBlock();
            }
        }
    }

    private void reserveBytes(long bytes) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, "$Type$ArrayState");
        usedBytes += bytes;
    }

    private void releaseBytes(long bytes) {
        breaker.addWithoutBreaking(-bytes);
        usedBytes -= bytes;
    }

    static long bytesUsedByPagesArray(int length) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * length
        );
    }

    static long bytesUsedByPage(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) $if(boolean)$Long.BYTES$else$$BYTES$$endif$ * length);
    }

    private static long bytesUsedByPartitionPage(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) $BYTES$ * length);
    }

    private static long bytesUsedBySeenPage(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    private static final class $Type$PartitionedState implements GroupingAggregatorFunction.PartitionedState {
        private static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf($Type$PartitionedState.class);
        private static final String LABEL = "$Type$ArrayState#partition";

        private final long baseBytes;
        private final $type$[][] values;
        private final boolean[][] seen;
$if(long)$
        private final int packShift;

        private $Type$PartitionedState(CircuitBreaker breaker, int partitionSize, boolean trackSeen, int packShift) {
            assert packShift == 0 || trackSeen == false;
            this.packShift = packShift;
            partitionSize = packedLength(partitionSize, packShift);
$else$

        private $Type$PartitionedState(CircuitBreaker breaker, int partitionSize, boolean trackSeen) {
$endif$
            baseBytes = BASE_RAM_USAGE + bytesUsedByPagesArray(NUM_PARTITIONS) + (trackSeen ? bytesUsedByPagesArray(NUM_PARTITIONS) : 0);
            long pageBytes = bytesUsedByPartitionPage(partitionSize) + (trackSeen ? bytesUsedBySeenPage(partitionSize) : 0);
            breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * pageBytes, LABEL);
            values = new $type$[NUM_PARTITIONS][partitionSize];
            seen = trackSeen ? new boolean[NUM_PARTITIONS][partitionSize] : null;
        }

        @Override
        public boolean hasAllValues(int partition) {
            return seen == null;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            long usedBytes = 0;
            if (values[partition] != null) {
                usedBytes += bytesUsedByPartitionPage(values[partition].length);
                values[partition] = null;
            }
            if (seen != null && seen[partition] != null) {
                usedBytes += bytesUsedBySeenPage(seen[partition].length);
                seen[partition] = null;
            }
            breaker.addWithoutBreaking(-usedBytes);
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            long usedBytes = baseBytes;
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                if (values[p] != null) {
                    usedBytes += bytesUsedByPartitionPage(values[p].length);
                    values[p] = null;
                }
                if (seen != null && seen[p] != null) {
                    usedBytes += bytesUsedBySeenPage(seen[p].length);
                    seen[p] = null;
                }
            }
            breaker.addWithoutBreaking(-usedBytes);
        }
    }

    private final class $Type$PartitionSplitter implements GroupingAggregatorFunction.PartitionSplitter {
        private final CircuitBreaker partitionBreaker;
        private $Type$PartitionedState partitionedState;

        private $Type$PartitionSplitter(CircuitBreaker partitionBreaker) {
            this.partitionBreaker = partitionBreaker;
$if(long)$
            final boolean trackSeen = trackingGroupIds();
            if (trackSeen) {
                leaveRangeOnly();
            }
            int partitionSize = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(Math.max(capacity, rangeEnd), NUM_PARTITIONS)), $BYTES$);
$else$
            int partitionSize = ArrayUtil.oversize(Math.max(1, Math.ceilDiv(capacity, NUM_PARTITIONS)), $BYTES$);
$endif$
$if(long)$
            partitionedState = new $Type$PartitionedState(partitionBreaker, partitionSize, trackSeen, trackSeen ? 0 : packShift());
$else$
            partitionedState = new $Type$PartitionedState(partitionBreaker, partitionSize, trackingGroupIds());
$endif$
        }

$if(long)$
        private int packShift() {
            long bits = 0;
            if (rangeOnly && init == 0) {
                // every value was appended once: the bits were tracked while appending
                bits = rangeBits;
            } else {
                final int numPages = Math.max(1, capacity >>> PAGE_SHIFT);
                for (int p = 0; p < numPages; p++) {
                    for (long value : pages[p]) {
                        bits |= value ^ (value >> (Long.SIZE - 1));
                    }
                }
            }
            if (bits >>> (Short.SIZE - 1) == 0) {
                return 2;
            }
            if (bits >>> (Integer.SIZE - 1) == 0) {
                return 1;
            }
            return 0;
        }

        private void splitPacked(int firstId, short[] shiftedIds, int[] batchPartitionCounts, int[] partitionOffsets) {
            final int packShift = partitionedState.packShift;
            final int valueBits = Long.SIZE >> packShift;
            final int indexMask = (1 << packShift) - 1;
            final long valueMask = (1L << valueBits) - 1;
            final int[][] car = carPages;
            if (car != null) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int count = batchPartitionCounts[p];
                    if (count == 0) {
                        continue;
                    }
                    final int offset = partitionOffsets[p];
                    ensurePartitionCapacity(p, packedLength(offset + count, packShift));
                    final long[] packed = partitionedState.values[p];
                    final int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < count; i++) {
                        final int id = firstId + shiftedIds[base + i];
                        final int index = offset + i;
                        final long value = car[id >>> CAR_SHIFT][id & CAR_MASK];
                        packed[index >>> packShift] |= (value & valueMask) << ((index & indexMask) * valueBits);
                    }
                }
                return;
            }
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                ensurePartitionCapacity(p, packedLength(offset + count, packShift));
                final long[] packed = partitionedState.values[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    assert id < capacity : id + ">=" + capacity;
                    final int index = offset + i;
                    packed[index >>> packShift] |= (get(id) & valueMask) << ((index & indexMask) * valueBits);
                }
            }
        }

$endif$
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
$if(long)$
            if (partitionedState.packShift != 0) {
                splitPacked(firstId, shiftedIds, batchPartitionCounts, partitionOffsets);
                return;
            }
$endif$
            if (partitionedState.seen == null) {
                splitWithAllValues(firstId, shiftedIds, batchSize, batchPartitionCounts, partitionOffsets);
                return;
            }
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                ensurePartitionCapacity(p, offset + count);
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    if (hasValue(id)) {
                        assert id < capacity : id + ">=" + capacity;
                        partitionedState.values[p][offset + i] = get(id);
                        partitionedState.seen[p][offset + i] = true;
                    }
                }
            }
        }

        void splitWithAllValues(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final int offset = partitionOffsets[p];
                ensurePartitionCapacity(p, offset + count);
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    assert id < capacity : id + ">=" + capacity;
                    partitionedState.values[p][offset + i] = get(id);
                }
            }
        }

        private void ensurePartitionCapacity(int partition, int minSize) {
            final $type$[] oldValues = partitionedState.values[partition];
            if (oldValues.length >= minSize) {
                return;
            }
            final int newSize = ArrayUtil.oversize(minSize, $BYTES$);
            partitionBreaker.addEstimateBytesAndMaybeBreak(bytesUsedByPartitionPage(newSize), $Type$PartitionedState.LABEL);
            partitionedState.values[partition] = Arrays.copyOf(oldValues, newSize);
            partitionBreaker.addWithoutBreaking(-bytesUsedByPartitionPage(oldValues.length));

            if (partitionedState.seen != null) {
                final boolean[] oldSeen = partitionedState.seen[partition];
                partitionBreaker.addEstimateBytesAndMaybeBreak(bytesUsedBySeenPage(newSize), $Type$PartitionedState.LABEL);
                partitionedState.seen[partition] = Arrays.copyOf(oldSeen, newSize);
                partitionBreaker.addWithoutBreaking(-bytesUsedBySeenPage(oldSeen.length));
            }
        }

        @Override
        public $Type$PartitionedState finish() {
            final $Type$PartitionedState result = partitionedState;
            partitionedState = null;
            return result;
        }

        @Override
        public void release(CircuitBreaker breaker) {
            if (partitionedState != null) {
                partitionedState.releaseAll(breaker);
                partitionedState = null;
            }
        }
    }

    GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        return new $Type$PartitionSplitter(breaker);
    }

$if(long)$
    private static int packedLength(int length, int packShift) {
        return (length + (1 << packShift) - 1) >>> packShift;
    }

    private long[] unpackedValues;

    private long[] unpack(long[] packed, int packShift) {
        final int length = packed.length << packShift;
        if (unpackedValues == null || unpackedValues.length < length) {
            final int newLength = ArrayUtil.oversize(length, Long.BYTES);
            reserveBytes(bytesUsedByPage(newLength));
            if (unpackedValues != null) {
                releaseBytes(bytesUsedByPage(unpackedValues.length));
            }
            unpackedValues = new long[newLength];
        }
        final long[] values = unpackedValues;
        final int valueBits = Long.SIZE >> packShift;
        final int valuesPerLong = 1 << packShift;
        final int signShift = Long.SIZE - valueBits;
        for (int w = 0, i = 0; w < packed.length; w++) {
            final long word = packed[w];
            for (int v = 0; v < valuesPerLong; v++, i++) {
                values[i] = word << (signShift - v * valueBits) >> signShift;
            }
        }
        return values;
    }

    $type$[] partitionValues(GroupingAggregatorFunction.PartitionedState source, int partition) {
        final $Type$PartitionedState state = ($Type$PartitionedState) source;
        final long[] values = state.values[partition];
        return state.packShift == 0 ? values : unpack(values, state.packShift);
    }

$else$
    $type$[] partitionValues(GroupingAggregatorFunction.PartitionedState source, int partition) {
        return (($Type$PartitionedState) source).values[partition];
    }

$endif$
    boolean[] partitionSeen(GroupingAggregatorFunction.PartitionedState source, int partition) {
        final boolean[][] seen = (($Type$PartitionedState) source).seen;
        return seen == null ? null : seen[partition];
    }

    void appendPartition($type$[] src, int firstId, int length) {
        final int end = firstId + length;
$if(long)$
        leaveRangeOnly();
$endif$
        assert end <= capacity : end + " > " + capacity;
$if(boolean)$
        for (int id = firstId, i = 0; id < end; id++, i++) {
            final long[] page = pages[id >>> PAGE_SHIFT];
            final int word = (id & PAGE_MASK) >>> 6;
            if (src[i]) {
                page[word] |= 1L << id;
            } else {
                page[word] &= ~(1L << id);
            }
        }
$else$
        for (int id = firstId, i = 0; id < end;) {
            final int indexInPage = id & PAGE_MASK;
            final int copyLength = Math.min(PAGE_SIZE - indexInPage, end - id);
            System.arraycopy(src, i, pages[id >>> PAGE_SHIFT], indexInPage, copyLength);
            id += copyLength;
            i += copyLength;
        }
$endif$
        trackGroupIds(firstId, end);
    }

    @Override
    public void close() {
        pages = null;
        final long bytes = usedBytes;
        usedBytes = 0;
        Releasables.close(() -> breaker.addWithoutBreaking(-bytes), super::close);
    }
}
