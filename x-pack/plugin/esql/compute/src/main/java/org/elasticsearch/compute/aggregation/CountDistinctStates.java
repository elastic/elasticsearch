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
import org.elasticsearch.search.aggregations.metrics.AbstractLinearCounting;
import org.elasticsearch.search.aggregations.metrics.HyperLogLogPlusPlus;

import java.util.Arrays;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

/**
 * The states of count distinct either in linear counting or HyperLogLog++
 */
final class CountDistinctStates {
    private CountDistinctStates() {}

    private static final String LABEL = "count_distinct";

    private static final int ENCODED_PRECISION = 25;
    private static final int MIN_TABLE_LENGTH = 16;

    static int threshold(int precision) {
        return (int) ((1 << precision) / (double) 4 * 0.75f);
    }

    private static void addHashToRegisters(byte[] registers, int precision, long hash) {
        final int register = (int) (hash >>> (Long.SIZE - precision));
        final int runLen = 1 + Math.min(Long.numberOfLeadingZeros(hash << precision), Long.SIZE - precision);
        registers[register] = (byte) Math.max(runLen, registers[register]);
    }

    private static void addEncodedToRegisters(byte[] registers, int precision, int encoded) {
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
     * Adds an encoded hash to a hash table - return false if the value is in the table already.
     */
    private static boolean addEncodedToTable(int[] table, int mask, int encoded) {
        assert encoded != 0;
        assert mask == table.length - 1;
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

    private static boolean isTableFull(int[] table, int size) {
        return size > table.length - (table.length >> 2);
    }

    private static int[] rehash(int[] table, int length) {
        final int[] rehashed = new int[length];
        for (int encoded : table) {
            if (encoded != 0) {
                addEncodedToTable(rehashed, length - 1, encoded);
            }
        }
        return rehashed;
    }

    private static void copyTableToRegisters(int[] table, byte[] registers, int precision) {
        for (int encoded : table) {
            if (encoded != 0) {
                addEncodedToRegisters(registers, precision, encoded);
            }
        }
    }

    private static long linearCounting(int size) {
        final long m = 1L << ENCODED_PRECISION;
        return Math.round(m * Math.log((double) m / (m - size)));
    }

    private static long hyperLogLog(byte[] registers, int precision) {
        double inverseSum = 0;
        int zeros = 0;
        for (byte runLen : registers) {
            inverseSum += 1. / (1L << runLen);
            if (runLen == 0) {
                zeros++;
            }
        }
        return AbstractHyperLogLog.cardinality(precision, inverseSum, zeros);
    }

    private static long ramOfInts(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Integer.BYTES);
    }

    private static long ramOfBytes(int length) {
        return RamUsageEstimator.alignObjectSize((long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length);
    }

    private static long ramOfPointers(int length) {
        return RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * length
        );
    }

    static final class SingleState implements AggregatorState {
        private final CircuitBreaker breaker;
        private final int precision;
        private final int threshold;

        private boolean closed = false;
        private int[] table;
        private int size;
        private byte[] registers;
        private long last;
        private boolean collected;

        SingleState(DriverContext driverContext, int precision) {
            this.breaker = driverContext.breaker();
            this.precision = HyperLogLogPlusPlus.precisionFromThreshold(precision);
            this.threshold = threshold(this.precision);
            breaker.addEstimateBytesAndMaybeBreak(ramOfInts(MIN_TABLE_LENGTH), LABEL);
            this.table = new int[MIN_TABLE_LENGTH];
        }

        void collect(long v) {
            if (v == last && collected) {
                return;
            }
            last = v;
            collected = true;
            final long hash = BitMixer.mix64(v);
            if (registers != null) {
                addHashToRegisters(registers, precision, hash);
            } else {
                addEncoded(AbstractLinearCounting.encodeHash(hash, precision));
            }
        }

        void collectBytes(BytesRef bytes) {
            collect(MixHash64.hash64(bytes));
        }

        private void addEncoded(int encoded) {
            if (registers != null) {
                addEncodedToRegisters(registers, precision, encoded);
                return;
            }
            assert isTableFull(table, size) == false;
            if (addEncodedToTable(table, table.length - 1, encoded) == false) {
                return;
            }
            size++;
            if (size > threshold) {
                moveToRegisters();
            } else if (isTableFull(table, size)) {
                breaker.addEstimateBytesAndMaybeBreak(ramOfInts(2 * table.length), LABEL);
                final int[] old = table;
                table = rehash(old, 2 * old.length);
                final int oldLength = old.length;
                breaker.addWithoutBreaking(-ramOfInts(oldLength));
            }
        }

        private void moveToRegisters() {
            final int registerLength = 1 << precision;
            breaker.addEstimateBytesAndMaybeBreak(ramOfBytes(registerLength), LABEL);
            registers = new byte[registerLength];
            copyTableToRegisters(table, registers, precision);
            final long tableBytes = ramOfInts(table.length);
            table = null;
            breaker.addWithoutBreaking(-tableBytes);
        }

        void merge(IntBlock values, BytesRef registerBytes) {
            if (values.isNull(0)) {
                return;
            }
            if (registerBytes.length == 0) {
                final int start = values.getFirstValueIndex(0);
                final int end = start + values.getValueCount(0);
                for (int i = start; i < end; i++) {
                    addEncoded(values.getInt(i));
                }
                return;
            }
            assert registerBytes.length == 1 << precision;
            if (registers == null) {
                moveToRegisters();
            }
            for (int i = 0; i < registers.length; i++) {
                registers[i] = (byte) Math.max(registers[i], registerBytes.bytes[registerBytes.offset + i]);
            }
        }

        long cardinality() {
            return registers != null ? hyperLogLog(registers, precision) : linearCounting(size);
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            assert blocks.length >= offset + 2;
            final BlockFactory blockFactory = driverContext.blockFactory();
            if (registers != null) {
                blocks[offset] = blockFactory.newConstantIntBlockWith(0, 1);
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
            if (closed == false) {
                closed = true;
                final long reservedBytes = table != null ? ramOfInts(table.length) : ramOfBytes(registers.length);
                breaker.addWithoutBreaking(-reservedBytes);
            }
        }
    }

    /**
     * A count per group. Each group has {@link #SLOTS} inline slots: if the first slot is non-zero they hold the group's
     * hashes, otherwise the second slot is the 1-based reference to its table or registers, or 0 for a group without values.
     * For a table, the third slot is its size and the fourth its mask, so that a probe does not wait for the table's length.
     */
    static final class GroupingState implements GroupingAggregatorState {
        private static final int SLOTS = 4; // 4 inline slots
        private static final int PAGE_SHIFT = 10;
        private static final int PAGE_MASK = (1 << PAGE_SHIFT) - 1;
        private static final int PAGE_LENGTH = SLOTS << PAGE_SHIFT;

        private final CircuitBreaker breaker;
        private final int precision;
        private final int threshold;
        private final int slots;

        private int[][] inlinePages = new int[0][];

        private int[][] tables = new int[0][];
        private byte[][] registers = new byte[0][];
        private int referenceCount;

        private long reservedBytes;
        private long last;
        private int lastGroup = -1;

        GroupingState(DriverContext driverContext, int precision) {
            this.breaker = driverContext.breaker();
            this.precision = HyperLogLogPlusPlus.precisionFromThreshold(precision);
            this.threshold = threshold(this.precision);
            this.slots = Math.min(SLOTS, threshold);
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seenGroupIds) {
            // a group without values counts 0
        }

        void ensureCapacity(int groupCount) {
            growInlinePages((groupCount + PAGE_MASK) >>> PAGE_SHIFT);
        }

        void collect(int groupId, long v) {
            if (groupId == lastGroup && v == last) {
                return;
            }
            last = v;
            lastGroup = groupId;
            final long hash = BitMixer.mix64(v);
            final int[] inlinePage = inlinePageForWrite(groupId);
            final int slot = slot(groupId);
            final int reference = referenceSlot(inlinePage, slot);
            if (reference >= 0 && registers[reference] != null) {
                addHashToRegisters(registers[reference], precision, hash);
            } else {
                add(inlinePage, slot, reference, AbstractLinearCounting.encodeHash(hash, precision));
            }
        }

        void collectBytes(int groupId, BytesRef bytes) {
            collect(groupId, MixHash64.hash64(bytes));
        }

        private int[] inlinePage(int groupId) {
            final int pageIndex = groupId >>> PAGE_SHIFT;
            return pageIndex < inlinePages.length ? inlinePages[pageIndex] : null;
        }

        private int[] inlinePageForWrite(int groupId) {
            final int pageIndex = groupId >>> PAGE_SHIFT;
            growInlinePages(pageIndex + 1);
            int[] page = inlinePages[pageIndex];
            if (page == null) {
                reserve(ramOfInts(PAGE_LENGTH));
                page = new int[PAGE_LENGTH];
                inlinePages[pageIndex] = page;
            }
            return page;
        }

        private static int slot(int groupId) {
            return (groupId & PAGE_MASK) * SLOTS;
        }

        private void growInlinePages(int count) {
            if (count > inlinePages.length) {
                final int oldLength = inlinePages.length;
                final int newLength = ArrayUtil.oversize(count, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
                reserve(ramOfPointers(newLength));
                inlinePages = Arrays.copyOf(inlinePages, newLength);
                release(ramOfPointers(oldLength));
            }
        }

        private static int referenceSlot(int[] inlinePage, int slot) {
            return inlinePage[slot] == 0 ? inlinePage[slot + 1] - 1 : -1;
        }

        private int inlineCount(int[] inlinePage, int slot) {
            int count = 0;
            while (count < slots && inlinePage[slot + count] != 0) {
                count++;
            }
            return count;
        }

        private void add(int[] inlinePage, int slot, int reference, int encoded) {
            if (reference >= 0) {
                addToReference(inlinePage, slot, reference, encoded);
                return;
            }
            for (int i = slot; i < slot + slots; i++) {
                final int value = inlinePage[i];
                if (value == encoded) {
                    return;
                }
                if (value == 0) {
                    inlinePage[i] = encoded;
                    return;
                }
            }
            addToReference(inlinePage, slot, moveToTable(inlinePage, slot, MIN_TABLE_LENGTH), encoded);
        }

        private int moveToTable(int[] inlinePage, int slot, int tableLength) {
            ensureReferenceCapacity();
            reserve(ramOfInts(tableLength));
            final int reference = referenceCount++;
            final int[] table = new int[tableLength];
            int nextSlot = slot;
            for (; nextSlot < slot + slots; nextSlot++) {
                final int encoded = inlinePage[nextSlot];
                if (encoded == 0) {
                    break;
                }
                addEncodedToTable(table, tableLength - 1, encoded);
                inlinePage[nextSlot] = 0;
            }
            tables[reference] = table;
            inlinePage[slot + 1] = reference + 1;
            inlinePage[slot + 2] = nextSlot - slot;
            inlinePage[slot + 3] = tableLength - 1;
            return reference;
        }

        private void ensureReferenceCapacity() {
            if (referenceCount == tables.length) {
                growTables();
            }
            if (referenceCount == registers.length) {
                growRegisters();
            }
        }

        private void growTables() {
            final int oldLength = tables.length;
            final int newLength = ArrayUtil.oversize(oldLength + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserve(ramOfPointers(newLength));
            tables = Arrays.copyOf(tables, newLength);
            release(ramOfPointers(oldLength));
        }

        private void growRegisters() {
            final int oldLength = registers.length;
            final int newLength = ArrayUtil.oversize(oldLength + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
            reserve(ramOfPointers(newLength));
            registers = Arrays.copyOf(registers, newLength);
            release(ramOfPointers(oldLength));
        }

        private void addToReference(int[] inlinePage, int slot, int reference, int encoded) {
            final byte[] groupRegisters = registers[reference];
            if (groupRegisters != null) {
                addEncodedToRegisters(groupRegisters, precision, encoded);
                return;
            }
            final int[] table = tables[reference];
            assert table != null;
            if (addEncodedToTable(table, inlinePage[slot + 3], encoded) == false) {
                return;
            }
            final int size = ++inlinePage[slot + 2];
            if (size > threshold) {
                moveToRegisters(reference);
            } else if (isTableFull(table, size)) {
                final int newLength = 2 * table.length;
                reserve(ramOfInts(newLength));
                tables[reference] = rehash(table, newLength);
                inlinePage[slot + 3] = newLength - 1;
                release(ramOfInts(table.length));
            }
        }

        private void moveToRegisters(int reference) {
            final int registerLength = 1 << precision;
            reserve(ramOfBytes(registerLength));
            final int[] table = tables[reference];
            final byte[] groupRegisters = new byte[registerLength];
            copyTableToRegisters(table, groupRegisters, precision);
            registers[reference] = groupRegisters;
            tables[reference] = null;
            release(ramOfInts(table.length));
        }

        private int moveInlineToRegisters(int[] inlinePage, int slot) {
            ensureReferenceCapacity();
            final int registerLength = 1 << precision;
            reserve(ramOfBytes(registerLength));
            final byte[] groupRegisters = new byte[registerLength];
            for (int i = slot; i < slot + slots; i++) {
                final int encoded = inlinePage[i];
                if (encoded == 0) {
                    break;
                }
                addEncodedToRegisters(groupRegisters, precision, encoded);
                inlinePage[i] = 0;
            }
            final int reference = referenceCount++;
            registers[reference] = groupRegisters;
            inlinePage[slot + 1] = reference + 1;
            return reference;
        }

        private byte[] registersForMerge(int[] inlinePage, int slot, int reference) {
            if (reference < 0) {
                reference = moveInlineToRegisters(inlinePage, slot);
            } else if (registers[reference] == null) {
                moveToRegisters(reference);
            }
            return registers[reference];
        }

        private int tableLengthFor(int count) {
            final int hashCount = Math.min(count, threshold);
            return Math.max(MIN_TABLE_LENGTH, BitUtil.nextHighestPowerOfTwo((int) ((hashCount * 4L + 2) / 3)));
        }

        void merge(int groupId, IntBlock values, BytesRef otherRegisters, int position) {
            if (values.isNull(position)) {
                return;
            }
            final int[] inlinePage = inlinePageForWrite(groupId);
            final int slot = slot(groupId);
            int reference = referenceSlot(inlinePage, slot);
            if (otherRegisters.length > 0) {
                assert otherRegisters.length == 1 << precision;
                final byte[] groupRegisters = registersForMerge(inlinePage, slot, reference);
                for (int i = 0; i < groupRegisters.length; i++) {
                    groupRegisters[i] = (byte) Math.max(groupRegisters[i], otherRegisters.bytes[otherRegisters.offset + i]);
                }
                return;
            }
            final int start = values.getFirstValueIndex(position);
            final int count = values.getValueCount(position);
            if (count <= slots) {
                for (int i = start; i < start + count; i++) {
                    add(inlinePage, slot, referenceSlot(inlinePage, slot), values.getInt(i));
                }
                return;
            }
            if (reference < 0) {
                reference = moveToTable(inlinePage, slot, tableLengthFor(count));
            }
            for (int i = start; i < start + count; i++) {
                addToReference(inlinePage, slot, reference, values.getInt(i));
            }
        }

        long cardinality(int groupId) {
            final int[] inlinePage = inlinePage(groupId);
            if (inlinePage == null) {
                return 0;
            }
            final int slot = slot(groupId);
            final int reference = referenceSlot(inlinePage, slot);
            if (reference < 0) {
                return linearCounting(inlineCount(inlinePage, slot));
            }
            byte[] groupRegisters = registers[reference];
            return groupRegisters != null ? hyperLogLog(groupRegisters, precision) : linearCounting(inlinePage[slot + 2]);
        }

        void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            assert blocks.length >= offset + 2;
            final BlockFactory blockFactory = driverContext.blockFactory();
            final int positions = selected.getPositionCount();
            try (
                IntBlock.Builder values = blockFactory.newIntBlockBuilder(estimateIntermediateValueCount(selected));
                BytesRefVector.Builder registersBuilder = blockFactory.newBytesRefVectorBuilder(positions)
            ) {
                final BytesRef empty = new BytesRef();
                final BytesRef groupRegisters = new BytesRef();
                for (int i = 0; i < positions; i++) {
                    final int groupId = selected.getInt(i);
                    final int[] inlinePage = inlinePage(groupId);
                    if (inlinePage == null) {
                        values.appendNull();
                        registersBuilder.appendBytesRef(empty);
                        continue;
                    }
                    final int slot = slot(groupId);
                    final int reference = referenceSlot(inlinePage, slot);
                    if (reference >= 0 && registers[reference] != null) {
                        values.appendInt(0);
                        groupRegisters.bytes = registers[reference];
                        groupRegisters.length = groupRegisters.bytes.length;
                        registersBuilder.appendBytesRef(groupRegisters);
                        continue;
                    }
                    registersBuilder.appendBytesRef(empty);
                    if (reference >= 0) {
                        values.beginPositionEntry();
                        for (int encoded : tables[reference]) {
                            if (encoded != 0) {
                                values.appendInt(encoded);
                            }
                        }
                        values.endPositionEntry();
                        continue;
                    }
                    final int count = inlineCount(inlinePage, slot);
                    if (count == 0) {
                        values.appendNull();
                    } else if (count == 1) {
                        values.appendInt(inlinePage[slot]);
                    } else {
                        values.beginPositionEntry();
                        for (int h = slot; h < slot + count; h++) {
                            values.appendInt(inlinePage[h]);
                        }
                        values.endPositionEntry();
                    }
                }
                blocks[offset] = values.build();
                blocks[offset + 1] = registersBuilder.build().asBlock();
            }
        }

        /**
         * Estimate the value count for the intermediate state to avoid resizing
         */
        private int estimateIntermediateValueCount(IntVector selected) {
            long count = 0;
            for (int i = 0; i < selected.getPositionCount(); i++) {
                final int groupId = selected.getInt(i);
                final int[] inlinePage = inlinePage(groupId);
                int hashes = 0;
                if (inlinePage != null) {
                    final int slot = slot(groupId);
                    final int reference = referenceSlot(inlinePage, slot);
                    if (reference < 0) {
                        hashes = inlineCount(inlinePage, slot);
                    } else if (registers[reference] == null) {
                        hashes = inlinePage[slot + 2];
                    }
                }
                count += Math.max(hashes, 1);
            }
            return Math.toIntExact(count);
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
                final int single = singles[i];
                final int count = single == 0 ? others[next++] : 1;
                if (count == 0) {
                    continue;
                }
                final int dstId = appendOnly ? dstIds[0] + i : dstIds[i];
                final int[] inlinePage = inlinePageForWrite(dstId);
                final int slot = slot(dstId);
                int reference = referenceSlot(inlinePage, slot);
                if (single != 0) {
                    add(inlinePage, slot, reference, single);
                    continue;
                }
                if (count == Partitions.REGISTERS_COUNT) {
                    final byte[] groupRegisters = registersForMerge(inlinePage, slot, reference);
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
                        add(inlinePage, slot, referenceSlot(inlinePage, slot), others[next++]);
                    }
                    continue;
                }
                if (reference < 0) {
                    reference = moveToTable(inlinePage, slot, tableLengthFor(count));
                }
                while (next < end) {
                    addToReference(inlinePage, slot, reference, others[next++]);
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
            reservedBytes = 0;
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
                baseBytes = BASE_RAM_USAGE + 2 * ramOfPointers(NUM_PARTITIONS);
                breaker.addEstimateBytesAndMaybeBreak(baseBytes + NUM_PARTITIONS * ramOfInts(PARTITION_WRITE_BATCH), LABEL);
                singles = new int[NUM_PARTITIONS][PARTITION_WRITE_BATCH];
            }

            @Override
            public boolean hasAllValues(int partition) {
                return true;
            }

            @Override
            public void releasePartition(CircuitBreaker breaker, int partition) {
                if (singles[partition] != null) {
                    long bytes = ramOfInts(singles[partition].length);
                    if (others[partition] != null) {
                        bytes += ramOfInts(others[partition].length);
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
                        final int[] inlinePage = inlinePage(groupId);
                        if (inlinePage == null) {
                            final int[] others = others(p, 1);
                            others[otherSizes[p]++] = 0;
                            continue;
                        }
                        final int slot = slot(groupId);
                        if (inlinePage[slot] != 0 && inlinePage[slot + 1] == 0) {
                            singles[offset + i] = inlinePage[slot];
                        } else {
                            addOther(p, inlinePage, slot);
                        }
                    }
                }
            }

            private void addOther(int p, int[] inlinePage, int slot) {
                final int reference = referenceSlot(inlinePage, slot);
                if (reference < 0) {
                    final int count = inlineCount(inlinePage, slot);
                    final int[] others = others(p, 1 + count);
                    int size = otherSizes[p];
                    others[size++] = count;
                    for (int i = slot; i < slot + count; i++) {
                        others[size++] = inlinePage[i];
                    }
                    otherSizes[p] = size;
                    return;
                }
                if (registers[reference] != null) {
                    final byte[] groupRegisters = registers[reference];
                    final int[] others = others(p, 1 + groupRegisters.length / Integer.BYTES);
                    int size = otherSizes[p];
                    others[size++] = Partitions.REGISTERS_COUNT;
                    for (int r = 0; r < groupRegisters.length; r += Integer.BYTES) {
                        others[size++] = ByteUtils.readIntLE(groupRegisters, r);
                    }
                    otherSizes[p] = size;
                    return;
                }
                final int count = inlinePage[slot + 2];
                final int[] others = others(p, 1 + count);
                int size = otherSizes[p];
                others[size++] = count;
                for (int encoded : tables[reference]) {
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
                partitionBreaker.addEstimateBytesAndMaybeBreak(ramOfInts(newLength), Partitions.LABEL);
                partitions.singles[p] = Arrays.copyOf(old, newLength);
                partitionBreaker.addWithoutBreaking(-ramOfInts(old.length));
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
                partitionBreaker.addEstimateBytesAndMaybeBreak(ramOfInts(newLength), Partitions.LABEL);
                partitions.others[p] = old == null ? new int[newLength] : Arrays.copyOf(old, newLength);
                if (old != null) {
                    partitionBreaker.addWithoutBreaking(-ramOfInts(old.length));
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
