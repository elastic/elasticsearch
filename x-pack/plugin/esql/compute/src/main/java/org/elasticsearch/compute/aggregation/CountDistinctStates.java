/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import com.carrotsearch.hppc.BitMixer;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.MixHash64;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.search.aggregations.metrics.AbstractHyperLogLog;
import org.elasticsearch.search.aggregations.metrics.HyperLogLogPlusPlus;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * The states of count distinct, as in HyperLogLog++: a count is the set of its hashes, each encoded on 32 bits,
 * while it has at most {@link #threshold} of them (linear counting), and HyperLogLog registers after that.
 */
final class CountDistinctStates {
    private CountDistinctStates() {}

    static final int REGISTERS_VALUE = 0;
    private static final String LABEL = "count_distinct";

    private static final int ENCODED_PRECISION = 25;
    private static final int MIN_TABLE_LENGTH = 16;

    static int threshold(int precision) {
        return (int) ((1 << precision) / (double) 4 * 0.75f);
    }

    /**
     * Encodes a hash on 32 bits that keep its register and its run length at any precision up to
     * {@link #ENCODED_PRECISION}. Never 0.
     */
    static int encode(long hash, int precision) {
        final long index = hash >>> (Long.SIZE - ENCODED_PRECISION);
        if ((index & ((1L << (ENCODED_PRECISION - precision)) - 1)) == 0) {
            final int runLen = 1 + Math.min(Long.numberOfLeadingZeros(hash << ENCODED_PRECISION), Long.SIZE - ENCODED_PRECISION);
            return (int) ((index << 7) | (runLen << 1) | 1);
        }
        return (int) (index << 1);
    }

    private static void addHash(byte[] registers, int precision, long hash) {
        final int register = (int) (hash >>> (Long.SIZE - precision));
        final int runLen = 1 + Math.min(Long.numberOfLeadingZeros(hash << precision), Long.SIZE - precision);
        if (runLen > registers[register]) {
            registers[register] = (byte) runLen;
        }
    }

    private static void addEncoded(byte[] registers, int precision, int encoded) {
        final int register;
        final int runLen;
        if ((encoded & 1) == 1) {
            register = (encoded >>> 7) >>> (ENCODED_PRECISION - precision);
            runLen = ((encoded >>> 1) & 0x3F) + (ENCODED_PRECISION - precision);
        } else {
            register = (encoded >>> 1) >>> (ENCODED_PRECISION - precision);
            runLen = 1 + Integer.numberOfLeadingZeros(encoded << (31 + precision - ENCODED_PRECISION));
        }
        if (runLen > registers[register]) {
            registers[register] = (byte) runLen;
        }
    }

    /**
     * Adds an encoded hash to an open addressing table that is not full, where 0 is an empty slot.
     * Returns false if the table has it already.
     */
    private static boolean addToTable(int[] table, int encoded) {
        final int mask = table.length - 1;
        final int mixed = encoded * 0x9E3779B9;
        for (int slot = (mixed ^ (mixed >>> 16)) & mask;; slot = (slot + 1) & mask) {
            final int value = table[slot];
            if (value == 0) {
                table[slot] = encoded;
                return true;
            }
            if (value == encoded) {
                return false;
            }
        }
    }

    /** The length of a table that holds {@code size} hashes at a load factor of at most 0.75. */
    private static int tableLength(int size) {
        return Math.max(MIN_TABLE_LENGTH, BitUtil.nextHighestPowerOfTwo((int) ((size * 4L + 2) / 3)));
    }

    private static boolean isFull(int[] table, int size) {
        return size > table.length - (table.length >> 2);
    }

    private static int[] rehash(int[] table, int length) {
        final int[] rehashed = new int[length];
        for (int encoded : table) {
            if (encoded != 0) {
                addToTable(rehashed, encoded);
            }
        }
        return rehashed;
    }

    private static byte[] toRegisters(int[] table, int precision) {
        final byte[] registers = new byte[1 << precision];
        for (int encoded : table) {
            if (encoded != 0) {
                addEncoded(registers, precision, encoded);
            }
        }
        return registers;
    }

    /** The linear counting estimate of a set of {@code size} encoded hashes. */
    private static long linearCounting(int size) {
        final long m = 1L << ENCODED_PRECISION;
        return Math.round(m * Math.log((double) m / (m - size)));
    }

    private static long bytesOfInts(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Integer.BYTES);
    }

    private static long bytesOfBytes(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    private static long bytesOfPointers(int length) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * length
        );
    }

    /** The HyperLogLog estimate of registers, with the bias correction of the cardinality aggregation. */
    private static final class Estimator extends AbstractHyperLogLog implements AbstractHyperLogLog.RunLenIterator {
        private byte[] registers;
        private int next;

        Estimator(int precision) {
            super(precision);
        }

        long estimate(byte[] registers) {
            this.registers = registers;
            this.next = -1;
            return cardinality(0);
        }

        @Override
        protected void addRunLen(long bucketOrd, int register, int runLen) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected RunLenIterator getRunLens(long bucketOrd) {
            return this;
        }

        @Override
        public boolean next() {
            return ++next < registers.length;
        }

        @Override
        public byte value() {
            return registers[next];
        }
    }

    static final class SingleState implements AggregatorState {
        private final CircuitBreaker breaker;
        private final int precision;
        private final int threshold;
        private final Estimator estimator;

        private int[] table;
        private int size;
        private byte[] registers;
        private long last;
        private boolean collected;

        SingleState(DriverContext driverContext, int precision) {
            this.breaker = driverContext.breaker();
            this.precision = HyperLogLogPlusPlus.precisionFromThreshold(precision);
            this.threshold = threshold(this.precision);
            this.estimator = new Estimator(this.precision);
            breaker.addEstimateBytesAndMaybeBreak(bytesOfInts(MIN_TABLE_LENGTH), LABEL);
            this.table = new int[MIN_TABLE_LENGTH];
        }

        void collect(long v) {
            // same as the last value - skip
            if (v == last && collected) {
                return;
            }
            last = v;
            collected = true;
            final long hash = BitMixer.mix64(v);
            if (registers != null) {
                addHash(registers, precision, hash);
            } else {
                add(encode(hash, precision));
            }
        }

        void collectBytes(BytesRef bytes) {
            collect(MixHash64.hash64(bytes));
        }

        private void add(int encoded) {
            if (registers != null) {
                addEncoded(registers, precision, encoded);
                return;
            }
            if (addToTable(table, encoded) == false) {
                return;
            }
            size++;
            if (size > threshold) {
                moveToRegisters();
            } else if (isFull(table, size)) {
                breaker.addEstimateBytesAndMaybeBreak(bytesOfInts(2 * table.length), LABEL);
                final int[] old = table;
                table = rehash(old, 2 * old.length);
                breaker.addWithoutBreaking(-bytesOfInts(old.length));
            }
        }

        private void moveToRegisters() {
            breaker.addEstimateBytesAndMaybeBreak(bytesOfBytes(1 << precision), LABEL);
            registers = toRegisters(table, precision);
            breaker.addWithoutBreaking(-bytesOfInts(table.length));
            table = null;
        }

        void merge(IntBlock values, BytesRef otherRegisters) {
            if (values.isNull(0)) {
                return;
            }
            if (otherRegisters.length == 0) {
                final int start = values.getFirstValueIndex(0);
                final int end = start + values.getValueCount(0);
                for (int i = start; i < end; i++) {
                    add(values.getInt(i));
                }
                return;
            }
            assert otherRegisters.length == 1 << precision;
            if (registers == null) {
                moveToRegisters();
            }
            for (int i = 0; i < registers.length; i++) {
                registers[i] = (byte) Math.max(registers[i], otherRegisters.bytes[otherRegisters.offset + i]);
            }
        }

        long cardinality() {
            return registers != null ? estimator.estimate(registers) : linearCounting(size);
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            assert blocks.length >= offset + 2;
            final BlockFactory blockFactory = driverContext.blockFactory();
            if (registers != null) {
                blocks[offset] = blockFactory.newConstantIntBlockWith(REGISTERS_VALUE, 1);
                blocks[offset + 1] = blockFactory.newConstantBytesRefBlockWith(new BytesRef(registers), 1);
                return;
            }
            try (IntBlock.Builder values = blockFactory.newIntBlockBuilder(size)) {
                if (size == 0) {
                    values.appendNull();
                } else {
                    values.beginPositionEntry();
                    for (int encoded : table) {
                        if (encoded != 0) {
                            values.appendInt(encoded);
                        }
                    }
                    values.endPositionEntry();
                }
                blocks[offset] = values.build();
            }
            blocks[offset + 1] = blockFactory.newConstantBytesRefBlockWith(new BytesRef(), 1);
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-(table != null ? bytesOfInts(table.length) : bytesOfBytes(registers.length)));
        }
    }

    /**
     * A count per group. A group has {@link #SLOTS} slots in a page. If the first slot is not 0, the slots are the
     * group's hashes. Otherwise the second slot is the 1-based index of the group's sketch, or 0 for a group without
     * values. A sketch is a hash table, and registers once the table is past {@link #threshold(int)}.
     */
    static final class GroupingState implements GroupingAggregatorState {
        private static final int SLOTS = 4;
        private static final int PAGE_SHIFT = 10;
        private static final int PAGE_MASK = (1 << PAGE_SHIFT) - 1;
        private static final int PAGE_LENGTH = SLOTS << PAGE_SHIFT;

        private final CircuitBreaker breaker;
        private final int precision;
        private final int threshold;
        private final int slots;
        private final Estimator estimator;

        private int[][] pages = new int[0][];
        private int pageCount;

        private int[][] tables = new int[0][];
        private int[] tableSizes = new int[0];
        private byte[][] registers = new byte[0][];
        private int sketchCount;

        private long reservedBytes;
        private long last;
        private int lastGroup = -1;

        GroupingState(DriverContext driverContext, int precision) {
            this.breaker = driverContext.breaker();
            this.precision = HyperLogLogPlusPlus.precisionFromThreshold(precision);
            this.threshold = threshold(this.precision);
            this.slots = Math.min(SLOTS, threshold);
            this.estimator = new Estimator(this.precision);
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seenGroupIds) {
            // handle by the group
        }

        void ensureCapacity(int groupCount) {
            growPages((groupCount + PAGE_MASK) >>> PAGE_SHIFT);
        }

        void collect(int groupId, long v) {
            // same as the last value - skip
            if (groupId == lastGroup && v == last) {
                return;
            }
            last = v;
            lastGroup = groupId;
            final long hash = BitMixer.mix64(v);
            final int[] page = page(groupId);
            final int slot = slot(groupId);
            final int sketch = sketch(page, slot);
            if (sketch >= 0 && registers[sketch] != null) {
                addHash(registers[sketch], precision, hash);
            } else {
                add(page, slot, sketch, encode(hash, precision));
            }
        }

        void collectBytes(int groupId, BytesRef bytes) {
            collect(groupId, MixHash64.hash64(bytes));
        }

        private int[] page(int groupId) {
            final int page = groupId >>> PAGE_SHIFT;
            if (page >= pageCount) {
                growPages(page + 1);
            }
            return pages[page];
        }

        private static int slot(int groupId) {
            return (groupId & PAGE_MASK) * SLOTS;
        }

        private void growPages(int count) {
            if (count > pages.length) {
                final int oldLength = pages.length;
                final int newLength = ArrayUtil.oversize(count, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
                reserve(bytesOfPointers(newLength));
                pages = Arrays.copyOf(pages, newLength);
                release(bytesOfPointers(oldLength));
            }
            while (pageCount < count) {
                reserve(bytesOfInts(PAGE_LENGTH));
                pages[pageCount++] = new int[PAGE_LENGTH];
            }
        }

        private static int sketch(int[] page, int slot) {
            return page[slot] == 0 ? page[slot + 1] - 1 : -1;
        }

        private int hashCount(int[] page, int slot) {
            int count = 0;
            while (count < slots && page[slot + count] != 0) {
                count++;
            }
            return count;
        }

        private void add(int groupId, int encoded) {
            final int[] page = page(groupId);
            final int slot = slot(groupId);
            add(page, slot, sketch(page, slot), encoded);
        }

        private void add(int[] page, int slot, int sketch, int encoded) {
            if (sketch >= 0) {
                addToSketch(sketch, encoded);
                return;
            }
            for (int i = slot; i < slot + slots; i++) {
                final int value = page[i];
                if (value == encoded) {
                    return;
                }
                if (value == 0) {
                    page[i] = encoded;
                    return;
                }
            }
            addToSketch(toSketch(page, slot, 1), encoded);
        }

        /** Moves the hashes of a group from its slots to a new sketch with room for {@code more} hashes. */
        private int toSketch(int[] page, int slot, int more) {
            if (sketchCount == tables.length) {
                growSketches();
            }
            final int count = hashCount(page, slot);
            final int length = tableLength(Math.min(count + more, threshold));
            reserve(bytesOfInts(length));
            final int sketch = sketchCount++;
            final int[] table = new int[length];
            for (int i = slot; i < slot + count; i++) {
                addToTable(table, page[i]);
                page[i] = 0;
            }
            tables[sketch] = table;
            tableSizes[sketch] = count;
            page[slot + 1] = sketch + 1;
            return sketch;
        }

        private void growSketches() {
            final int oldLength = tables.length;
            final int newLength = ArrayUtil.oversize(oldLength + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserve(2 * bytesOfPointers(newLength) + bytesOfInts(newLength));
            tables = Arrays.copyOf(tables, newLength);
            tableSizes = Arrays.copyOf(tableSizes, newLength);
            registers = Arrays.copyOf(registers, newLength);
            release(2 * bytesOfPointers(oldLength) + bytesOfInts(oldLength));
        }

        private void addToSketch(int sketch, int encoded) {
            final byte[] sketchRegisters = registers[sketch];
            if (sketchRegisters != null) {
                addEncoded(sketchRegisters, precision, encoded);
                return;
            }
            final int[] table = tables[sketch];
            if (addToTable(table, encoded) == false) {
                return;
            }
            final int size = ++tableSizes[sketch];
            if (size > threshold) {
                moveToRegisters(sketch);
            } else if (isFull(table, size)) {
                resizeTable(sketch, 2 * table.length);
            }
        }

        private void resizeTable(int sketch, int length) {
            reserve(bytesOfInts(length));
            final int[] old = tables[sketch];
            tables[sketch] = rehash(old, length);
            release(bytesOfInts(old.length));
        }

        private void moveToRegisters(int sketch) {
            reserve(bytesOfBytes(1 << precision));
            final int[] table = tables[sketch];
            registers[sketch] = toRegisters(table, precision);
            tables[sketch] = null;
            release(bytesOfInts(table.length));
        }

        /** The sketch of a group, with room for {@code count} more hashes. */
        private int sketchFor(int groupId, int count) {
            final int[] page = page(groupId);
            final int slot = slot(groupId);
            final int sketch = sketch(page, slot);
            if (sketch < 0) {
                return toSketch(page, slot, count);
            }
            final int[] table = tables[sketch];
            if (table != null) {
                final int length = tableLength(Math.min(tableSizes[sketch] + count, threshold));
                if (length > table.length) {
                    resizeTable(sketch, length);
                }
            }
            return sketch;
        }

        /** The registers of a group, which moves its hashes to them if it has none yet. */
        private byte[] registersFor(int groupId) {
            final int[] page = page(groupId);
            final int slot = slot(groupId);
            int sketch = sketch(page, slot);
            if (sketch < 0) {
                sketch = toSketch(page, slot, 0);
            }
            if (registers[sketch] == null) {
                moveToRegisters(sketch);
            }
            return registers[sketch];
        }

        void merge(int groupId, IntBlock values, BytesRef otherRegisters, int position) {
            if (values.isNull(position)) {
                return;
            }
            if (otherRegisters.length > 0) {
                assert otherRegisters.length == 1 << precision;
                final byte[] groupRegisters = registersFor(groupId);
                for (int i = 0; i < groupRegisters.length; i++) {
                    groupRegisters[i] = (byte) Math.max(groupRegisters[i], otherRegisters.bytes[otherRegisters.offset + i]);
                }
                return;
            }
            final int start = values.getFirstValueIndex(position);
            final int count = values.getValueCount(position);
            if (count <= slots) {
                for (int i = start; i < start + count; i++) {
                    add(groupId, values.getInt(i));
                }
                return;
            }
            final int sketch = sketchFor(groupId, count);
            for (int i = start; i < start + count; i++) {
                addToSketch(sketch, values.getInt(i));
            }
        }

        long cardinality(int groupId) {
            final int[] page = page(groupId);
            final int slot = slot(groupId);
            final int sketch = sketch(page, slot);
            if (sketch < 0) {
                return linearCounting(hashCount(page, slot));
            }
            return registers[sketch] != null ? estimator.estimate(registers[sketch]) : linearCounting(tableSizes[sketch]);
        }

        void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            assert blocks.length >= offset + 2;
            final BlockFactory blockFactory = driverContext.blockFactory();
            final int positions = selected.getPositionCount();
            try (
                IntBlock.Builder values = blockFactory.newIntBlockBuilder(positions);
                BytesRefVector.Builder registersBuilder = blockFactory.newBytesRefVectorBuilder(positions)
            ) {
                final BytesRef none = new BytesRef();
                final BytesRef groupRegisters = new BytesRef();
                for (int i = 0; i < positions; i++) {
                    final int groupId = selected.getInt(i);
                    final int[] page = page(groupId);
                    final int slot = slot(groupId);
                    final int sketch = sketch(page, slot);
                    if (sketch >= 0 && registers[sketch] != null) {
                        values.appendInt(REGISTERS_VALUE);
                        groupRegisters.bytes = registers[sketch];
                        groupRegisters.length = groupRegisters.bytes.length;
                        registersBuilder.appendBytesRef(groupRegisters);
                        continue;
                    }
                    registersBuilder.appendBytesRef(none);
                    if (sketch >= 0) {
                        values.beginPositionEntry();
                        for (int encoded : tables[sketch]) {
                            if (encoded != 0) {
                                values.appendInt(encoded);
                            }
                        }
                        values.endPositionEntry();
                        continue;
                    }
                    final int count = hashCount(page, slot);
                    if (count == 0) {
                        values.appendNull();
                    } else if (count == 1) {
                        values.appendInt(page[slot]);
                    } else {
                        values.beginPositionEntry();
                        for (int h = slot; h < slot + count; h++) {
                            values.appendInt(page[h]);
                        }
                        values.endPositionEntry();
                    }
                }
                blocks[offset] = values.build();
                blocks[offset + 1] = registersBuilder.build().asBlock();
            }
        }

        GroupingAggregatorFunction.PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            return new Splitter(breaker);
        }

        void combinePartition(
            GroupingAggregatorFunction.PartitionedState source,
            int partition,
            boolean appendOnly,
            int[] dstIds,
            int length
        ) {
            final Partitions partitions = (Partitions) source;
            final int[] singles = partitions.singles[partition];
            final int[] others = partitions.others[partition];
            int next = 0;
            for (int i = 0; i < length; i++) {
                final int dstId = appendOnly ? dstIds[0] + i : dstIds[i];
                final int single = singles[i];
                if (single != 0) {
                    add(dstId, single);
                    continue;
                }
                final int count = others[next++];
                if (count == Partitions.REGISTERS_COUNT) {
                    final byte[] groupRegisters = registersFor(dstId);
                    for (int r = 0; r < groupRegisters.length; r += Integer.BYTES) {
                        final int four = others[next++];
                        groupRegisters[r] = (byte) Math.max(groupRegisters[r], (byte) four);
                        groupRegisters[r + 1] = (byte) Math.max(groupRegisters[r + 1], (byte) (four >>> 8));
                        groupRegisters[r + 2] = (byte) Math.max(groupRegisters[r + 2], (byte) (four >>> 16));
                        groupRegisters[r + 3] = (byte) Math.max(groupRegisters[r + 3], (byte) (four >>> 24));
                    }
                    continue;
                }
                final int end = next + count;
                if (count <= slots) {
                    while (next < end) {
                        add(dstId, others[next++]);
                    }
                    continue;
                }
                final int sketch = sketchFor(dstId, count);
                while (next < end) {
                    addToSketch(sketch, others[next++]);
                }
            }
        }

        private void reserve(long bytes) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            reservedBytes += bytes;
        }

        private void release(long bytes) {
            breaker.addWithoutBreaking(-bytes);
            reservedBytes -= bytes;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-reservedBytes);
        }

        /** The groups of each partition: a group with a single hash in {@link #singles}, any other in {@link #others}. */
        private static final class Partitions implements GroupingAggregatorFunction.PartitionedState {
            private static final long BASE_RAM_USAGE = RamUsageEstimator.shallowSizeOf(Partitions.class);
            private static final String LABEL = "count_distinct#partition";
            /** Marks a group with registers in {@link #others}, in place of its number of hashes. */
            static final int REGISTERS_COUNT = -1;

            private final long baseBytes;
            /** The hash of each group, or 0 for a group that is in {@link #others}. */
            private final int[][] singles;
            /**
             * The other groups in order: the number of hashes and the hashes, or {@link #REGISTERS_COUNT} and the
             * registers, four per int.
             */
            private final int[][] others = new int[NUM_PARTITIONS][];

            Partitions(CircuitBreaker breaker) {
                baseBytes = BASE_RAM_USAGE + 2 * bytesOfPointers(NUM_PARTITIONS);
                breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * bytesOfInts(PARTITION_WRITE_BATCH), LABEL);
                singles = new int[NUM_PARTITIONS][PARTITION_WRITE_BATCH];
            }

            @Override
            public boolean hasAllValues(int partition) {
                return true;
            }

            @Override
            public void releasePartition(CircuitBreaker breaker, int partition) {
                if (singles[partition] != null) {
                    long bytes = bytesOfInts(singles[partition].length);
                    if (others[partition] != null) {
                        bytes += bytesOfInts(others[partition].length);
                    }
                    breaker.addWithoutBreaking(-bytes);
                    singles[partition] = null;
                    others[partition] = null;
                }
            }

            @Override
            public void releaseAll(CircuitBreaker breaker) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    releasePartition(breaker, p);
                }
                breaker.addWithoutBreaking(-baseBytes);
            }
        }

        private final class Splitter implements GroupingAggregatorFunction.PartitionSplitter {
            private final CircuitBreaker partitionBreaker;
            /** The number of ints written to each partition's {@link Partitions#others}. */
            private final int[] otherSizes = new int[NUM_PARTITIONS];
            private Partitions partitions;

            Splitter(CircuitBreaker partitionBreaker) {
                this.partitionBreaker = partitionBreaker;
                this.partitions = new Partitions(partitionBreaker);
            }

            @Override
            public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    final int count = batchPartitionCounts[p];
                    if (count == 0) {
                        continue;
                    }
                    final int offset = partitionOffsets[p];
                    final int[] singles = singles(p, offset + count);
                    final int base = p * PARTITION_WRITE_BATCH;
                    for (int i = 0; i < count; i++) {
                        final int groupId = firstId + shiftedIds[base + i];
                        final int[] page = page(groupId);
                        final int slot = slot(groupId);
                        if (page[slot] != 0 && page[slot + 1] == 0) {
                            singles[offset + i] = page[slot];
                        } else {
                            addOther(p, page, slot);
                        }
                    }
                }
            }

            private void addOther(int p, int[] page, int slot) {
                final int sketch = sketch(page, slot);
                if (sketch < 0) {
                    final int count = hashCount(page, slot);
                    final int[] others = others(p, 1 + count);
                    int size = otherSizes[p];
                    others[size++] = count;
                    for (int i = slot; i < slot + count; i++) {
                        others[size++] = page[i];
                    }
                    otherSizes[p] = size;
                    return;
                }
                if (registers[sketch] != null) {
                    final byte[] groupRegisters = registers[sketch];
                    final int[] others = others(p, 1 + groupRegisters.length / Integer.BYTES);
                    int size = otherSizes[p];
                    others[size++] = Partitions.REGISTERS_COUNT;
                    for (int r = 0; r < groupRegisters.length; r += Integer.BYTES) {
                        others[size++] = ByteUtils.readIntLE(groupRegisters, r);
                    }
                    otherSizes[p] = size;
                    return;
                }
                final int[] others = others(p, 1 + tableSizes[sketch]);
                int size = otherSizes[p];
                others[size++] = tableSizes[sketch];
                for (int encoded : tables[sketch]) {
                    if (encoded != 0) {
                        others[size++] = encoded;
                    }
                }
                otherSizes[p] = size;
            }

            private int[] singles(int p, int minLength) {
                final int[] old = partitions.singles[p];
                if (old.length >= minLength) {
                    return old;
                }
                final int newLength = Math.max(minLength, 2 * old.length);
                partitionBreaker.addEstimateBytesAndMaybeBreak(bytesOfInts(newLength), Partitions.LABEL);
                partitions.singles[p] = Arrays.copyOf(old, newLength);
                partitionBreaker.addWithoutBreaking(-bytesOfInts(old.length));
                return partitions.singles[p];
            }

            /** The others of a partition, with room for {@code more} more ints. */
            private int[] others(int p, int more) {
                final int[] old = partitions.others[p];
                final int minLength = otherSizes[p] + more;
                if (old != null && old.length >= minLength) {
                    return old;
                }
                final int newLength = ArrayUtil.oversize(minLength, Integer.BYTES);
                partitionBreaker.addEstimateBytesAndMaybeBreak(bytesOfInts(newLength), Partitions.LABEL);
                partitions.others[p] = old == null ? new int[newLength] : Arrays.copyOf(old, newLength);
                if (old != null) {
                    partitionBreaker.addWithoutBreaking(-bytesOfInts(old.length));
                }
                return partitions.others[p];
            }

            @Override
            public GroupingAggregatorFunction.PartitionedState finish() {
                final Partitions result = partitions;
                partitions = null;
                return result;
            }

            @Override
            public void release(CircuitBreaker breaker) {
                if (partitions != null) {
                    partitions.releaseAll(breaker);
                    partitions = null;
                }
            }
        }
    }
}
