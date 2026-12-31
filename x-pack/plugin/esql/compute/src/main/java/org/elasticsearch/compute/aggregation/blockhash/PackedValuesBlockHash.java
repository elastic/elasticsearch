/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.mvdedupe.BatchEncoder;
import org.elasticsearch.compute.operator.mvdedupe.MultivalueDedupe;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.BytesRefSwissHash;
import org.elasticsearch.swisshash.FixedLongsSwissHash;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

/**
 * Maps any number of columns to a group ids with every unique combination resulting
 * in a unique group id. Works by unique-ing the values of each column and concatenating
 * the combinatorial explosion of all values into a byte array and then hashing each
 * byte array. If the values are
 * <pre>{@code
 *     a=(1, 2, 3) b=(2, 3) c=(4, 5, 5)
 * }</pre>
 * Then you get these grouping keys:
 * <pre>{@code
 *     1, 2, 4
 *     1, 2, 5
 *     1, 3, 4
 *     1, 3, 5
 *     2, 2, 4
 *     2, 2, 5
 *     2, 3, 4
 *     2, 3, 5
 *     3, 2, 4
 *     3, 3, 5
 * }</pre>
 * <p>
 *     The iteration order in the above is how we do it - it's as though it's
 *     nested {@code for} loops with the first column being the outer-most loop
 *     and the last column being the inner-most loop. See {@link Group} for more.
 * </p>
 * <p>
 *     With {@code wholeMultivalues}, each position is one key and a multivalue is kept as a list. Positions without
 *     a multivalue pack as usual and keep the batch paths. A position with one sets a marker bit after the null bits
 *     and packs, for each column, its value count and then its values in block order.
 * </p>
 */
public final class PackedValuesBlockHash extends PartitionedBlockHash {
    static final int DEFAULT_BATCH_SIZE = Math.toIntExact(ByteSizeValue.ofKb(10).getBytes());

    private final int emitBatchSize;
    final BytesRefHashTable bytesRefHash;
    final FixedLongsSwissHash fixedLongsHash;
    private final FixedLongsBatchWork fixedWork;
    private final int[] fixedWordIdx;
    private final int[] fixedBitShift;
    private final int fixedWordCount;
    private final int nullTrackingBytes;
    private final BreakingBytesRefBuilder bytes;
    private final List<GroupSpec> specs;
    private final BatchWork batchWork;
    private final boolean wholeMultivalues;
    private boolean seenNull;
    private boolean seenMultivalue;

    PackedValuesBlockHash(List<GroupSpec> specs, BlockFactory blockFactory, int emitBatchSize) {
        this(specs, blockFactory, blockFactory.breaker(), emitBatchSize, false, true);
    }

    PackedValuesBlockHash(List<GroupSpec> specs, BlockFactory blockFactory, int emitBatchSize, boolean wholeMultivalues) {
        this(specs, blockFactory, blockFactory.breaker(), emitBatchSize, wholeMultivalues, true);
    }

    PackedValuesBlockHash(
        List<GroupSpec> specs,
        BlockFactory blockFactory,
        int emitBatchSize,
        boolean wholeMultivalues,
        boolean runCombineEnabled
    ) {
        this(specs, blockFactory, blockFactory.breaker(), emitBatchSize, wholeMultivalues, runCombineEnabled);
    }

    PackedValuesBlockHash(List<GroupSpec> specs, BlockFactory blockFactory, CircuitBreaker circuitBreaker, int emitBatchSize) {
        this(specs, blockFactory, circuitBreaker, emitBatchSize, false, true);
    }

    /*
     * This constructor is also used by {@code PackedValuesBlockHashCircuitBreakerTests} to provide different circuit breakers
     * to bytesRefHash and bytes on the BytesRef fallback path; the FixedLongsSwissHash path uses {@code blockFactory.breaker()}.
     * Production code should use the primary constructor above and provide the same breaker for both.
     */
    private PackedValuesBlockHash(
        List<GroupSpec> specs,
        BlockFactory blockFactory,
        CircuitBreaker circuitBreaker,
        int emitBatchSize,
        boolean wholeMultivalues,
        boolean runCombineEnabled
    ) {
        super(blockFactory);
        this.specs = specs;
        this.emitBatchSize = emitBatchSize;
        this.wholeMultivalues = wholeMultivalues;
        // With whole multivalues, one more bit marks the positions that hold a multivalue.
        this.nullTrackingBytes = (specs.size() + (wholeMultivalues ? 1 : 0) + 7) / 8;
        final int[] columnOffsets = new int[specs.size()];
        int keyLength = nullTrackingBytes;
        boolean allFixedWidth = true;
        boolean fixedLongsEligible = specs.isEmpty() == false && specs.size() <= Long.SIZE;
        boolean variableWidthSupported = true;
        for (int g = 0; g < specs.size(); g++) {
            ElementType type = specs.get(g).elementType();
            int size = elementSize(type);
            if (size <= 0) {
                fixedLongsEligible = false;
            }
            if (size < 0) {
                allFixedWidth = false;
            } else if (allFixedWidth) {
                columnOffsets[g] = keyLength;
                keyLength += size;
            }
            // Variable-width path supports the same fixed-width set + BYTES_REF; everything else (e.g. NULL) excluded.
            if (type != ElementType.BOOLEAN
                && type != ElementType.INT
                && type != ElementType.LONG
                && type != ElementType.DOUBLE
                && type != ElementType.BYTES_REF) {
                variableWidthSupported = false;
            }
        }
        final int[] wordIdx = allFixedWidth && fixedLongsEligible ? new int[specs.size()] : null;
        final int[] bitShift = allFixedWidth && fixedLongsEligible ? new int[specs.size()] : null;
        final int wordCount = allFixedWidth && fixedLongsEligible ? computeFixedWordLayout(specs, wordIdx, bitShift) : -1;
        final boolean useFixedLongs = allFixedWidth
            && fixedLongsEligible
            && wholeMultivalues == false
            && wordCount >= 1
            && wordCount <= FixedLongsSwissHash.MAX_WORDS
            && HashImplFactory.SWISS_HASH_AVAILABLE;
        if (useFixedLongs) {
            this.fixedWordIdx = wordIdx;
            this.fixedBitShift = bitShift;
            this.fixedWordCount = wordCount;
            this.bytesRefHash = null;
            this.bytes = null;
            this.batchWork = null;
            this.fixedLongsHash = HashImplFactory.newFixedLongsHash(blockFactory, wordCount, specs.size() > Byte.SIZE);
            boolean success = false;
            try {
                this.fixedWork = new FixedLongsBatchWork(
                    fixedLongsHash,
                    wordIdx,
                    bitShift,
                    wordCount,
                    emitBatchSize,
                    blockFactory,
                    specs,
                    runCombineEnabled
                );
                success = true;
            } finally {
                if (success == false) {
                    close();
                }
            }
        } else {
            this.fixedWordIdx = null;
            this.fixedBitShift = null;
            this.fixedWordCount = -1;
            this.fixedLongsHash = null;
            this.fixedWork = null;
            this.bytesRefHash = HashImplFactory.newBytesRefHash(blockFactory);
            boolean success = false;
            try {
                this.bytes = new BreakingBytesRefBuilder(circuitBreaker, "PackedValuesBlockHash", this.nullTrackingBytes);
                if (allFixedWidth && bytesRefHash instanceof BytesRefSwissHash swiss) {
                    this.batchWork = new FixedWidthBatchWork(swiss, columnOffsets, keyLength, emitBatchSize, blockFactory, specs);
                } else if (variableWidthSupported && bytesRefHash instanceof BytesRefSwissHash swiss) {
                    this.batchWork = new VariableWidthBatchWork(
                        swiss,
                        emitBatchSize,
                        blockFactory,
                        specs,
                        nullTrackingBytes,
                        runCombineEnabled
                    );
                } else {
                    this.batchWork = null;
                }
                success = true;
            } finally {
                if (success == false) {
                    close();
                }
            }
        }
    }

    /**
     * Assigns each fixed-width non-null column to a {@code (wordIdx, bitShift)} slot inside a packed {@code long[wordCount]},
     * greedily placing wider columns first so columns never cross a {@code long} boundary.
     */
    private static int computeFixedWordLayout(List<GroupSpec> specs, int[] wordIdx, int[] bitShift) {
        int word = 0;
        int bitPos = 0;
        final int[] widths = { Long.BYTES, Integer.BYTES, Byte.BYTES };
        for (int targetWidth : widths) {
            final int targetBits = targetWidth * Byte.SIZE;
            for (int g = 0; g < specs.size(); g++) {
                if (elementSize(specs.get(g).elementType()) != targetWidth) {
                    continue;
                }
                if (bitPos + targetBits > Long.SIZE) {
                    word++;
                    bitPos = 0;
                }
                wordIdx[g] = word;
                bitShift[g] = bitPos;
                bitPos += targetBits;
            }
        }
        return bitPos == 0 ? word : word + 1;
    }

    @Override
    public void add(Page page, GroupingAggregatorFunction.AddInput addInput) {
        if (fixedLongsHash != null) {
            if (allVectors(page)) {
                fixedWork.bulkAdd(page, addInput, false);
                return;
            }
            if (allSingleValued(page)) {
                seenNull |= mayHaveNulls(page);
                fixedWork.bulkAdd(page, addInput, true);
                return;
            }
            try (FixedLongsAddWork work = new FixedLongsAddWork(page, addInput, DEFAULT_BATCH_SIZE, new Block[0])) {
                work.add();
            }
            return;
        }
        if (batchWork != null) {
            if (allVectors(page)) {
                batchWork.bulkAdd(page, addInput);
                return;
            }
            // A column holding no value at a position packs as no bytes, plus its bit in the key's null prefix.
            // Several values at one position still need the encoders.
            if (batchWork.supportsNulls() && allSingleValued(page)) {
                seenNull |= mayHaveNulls(page);
                batchWork.bulkAdd(page, addInput);
                return;
            }
        }
        add(page, addInput, DEFAULT_BATCH_SIZE);
    }

    /**
     * Like {@link #add(Page, GroupingAggregatorFunction.AddInput)}, but with {@code skipMultivalues} a position where any key
     * has more than one value gets a {@code null} group and adds nothing, rather than a group for every combination of its
     * values. The add-side twin of the {@code multivaluesMiss} option of
     * {@link #lookup(Page, BlockFactory, ByteSizeValue, boolean)}: a caller that treats multivalued keys as invalid can keep
     * them out of the hash without copying the key blocks. A page with no multivalued key keeps the fast paths.
     */
    public void add(Page page, GroupingAggregatorFunction.AddInput addInput, boolean skipMultivalues) {
        Block[] multivaluedKeys = skipMultivalues ? multivaluedKeys(page) : new Block[0];
        if (multivaluedKeys.length == 0) {
            add(page, addInput);
            return;
        }
        if (fixedLongsHash != null) {
            try (FixedLongsAddWork work = new FixedLongsAddWork(page, addInput, DEFAULT_BATCH_SIZE, multivaluedKeys)) {
                work.add();
            }
            return;
        }
        try (AddWork work = new AddWork(page, addInput, DEFAULT_BATCH_SIZE, multivaluedKeys)) {
            work.add();
        }
    }

    /**
     * The key blocks of {@code page} with a multivalued position. These are the raw blocks because the encoders deduplicate
     * values, and a key like {@code [7, 7]} is still multivalued.
     */
    private Block[] multivaluedKeys(Page page) {
        return specs.stream().map(s -> page.<Block>getBlock(s.channel())).filter(Block::doesHaveMultivaluedFields).toArray(Block[]::new);
    }

    private static boolean anyMultivalued(Block[] keys, int position) {
        for (Block key : keys) {
            if (key.getValueCount(position) > 1) {
                return true;
            }
        }
        return false;
    }

    /** Moves every group past the current position's values without hashing them. */
    private static void skipValues(Group[] groups) {
        for (Group group : groups) {
            group.valueOffset += group.valueCount;
        }
    }

    /** Whether any key column of the page holds no value at some position. */
    private boolean mayHaveNulls(Page page) {
        for (GroupSpec spec : specs) {
            if (page.getBlock(spec.channel()).mayHaveNulls()) {
                return true;
            }
        }
        return false;
    }

    /** Whether every key column holds at most one value at every position of the page. */
    private boolean allSingleValued(Page page) {
        for (GroupSpec spec : specs) {
            final Block block = page.getBlock(spec.channel());
            if (block.asVector() == null && block.mayHaveMultivaluedFields()) {
                return false;
            }
        }
        return true;
    }

    private boolean allVectors(Page page) {
        for (GroupSpec spec : specs) {
            if (page.getBlock(spec.channel()).asVector() == null) {
                return false;
            }
        }
        return true;
    }

    void add(Page page, GroupingAggregatorFunction.AddInput addInput, int batchSize) {
        if (fixedLongsHash != null) {
            try (FixedLongsAddWork work = new FixedLongsAddWork(page, addInput, batchSize, new Block[0])) {
                work.add();
            }
            return;
        }
        try (AddWork work = new AddWork(page, addInput, batchSize, new Block[0])) {
            work.add();
        }
    }

    /**
     * The on-heap representation of a {@code for} loop for each group key.
     */
    private static class Group implements Releasable {
        final GroupSpec spec;
        final BatchEncoder encoder;
        int positionOffset;
        int valueOffset;
        /**
         * The number of values we've written for this group. Think of it as
         * the loop variable in a {@code for} loop.
         */
        int writtenValues;
        /**
         * The number of values of this group at this position. Think of it as
         * the maximum value in a {@code for} loop.
         */
        int valueCount;
        int bytesStart;

        /**
         * @param direct read each value from the block only when it's hashed, rather than deduplicating and copying a batch
         *               of positions up front. Whole multivalues need it, and so does skipping multivalued positions, which
         *               would otherwise copy the values it skips.
         */
        Group(GroupSpec spec, Page page, int batchSize, boolean direct) {
            this.spec = spec;
            Block block = page.getBlock(spec.channel());
            this.encoder = direct ? MultivalueDedupe.directEncoder(block) : MultivalueDedupe.batchEncoder(block, batchSize, true);
        }

        @Override
        public void close() {
            encoder.close();
        }
    }

    class AddWork extends AddPage {
        final Group[] groups;
        final int positionCount;
        /** Key blocks whose multivalued positions are skipped. Empty unless the caller asked to skip multivalues. */
        private final Block[] skippedMultivaluedKeys;
        int position;

        AddWork(Page page, GroupingAggregatorFunction.AddInput addInput, int batchSize, Block[] skippedMultivaluedKeys) {
            super(blockFactory, emitBatchSize, addInput);
            this.skippedMultivaluedKeys = skippedMultivaluedKeys;
            Group[] groups = new Group[specs.size()];
            boolean success = false;
            try {
                for (int g = 0; g < groups.length; g++) {
                    groups[g] = new Group(specs.get(g), page, batchSize, wholeMultivalues || skippedMultivaluedKeys.length > 0);
                }
                success = true;
            } finally {
                if (success == false) {
                    // The encoders hold a reference to their block.
                    Releasables.closeExpectNoException(groups);
                }
            }
            this.groups = groups;
            this.positionCount = page.getPositionCount();
        }

        /**
         * Encodes one permutation of the keys at time into {@link #bytes} and adds it
         * to the {@link #bytesRefHash}. The encoding is mostly provided by
         * {@link BatchEncoder} with nulls living in a bit mask at the front of the bytes.
         */
        void add() {
            for (position = 0; position < positionCount; position++) {
                boolean singleEntry = startPosition(groups, bytes);
                if (anyMultivalued(skippedMultivaluedKeys, position)) {
                    appendNullSv(position);
                    skipValues(groups);
                } else if (singleEntry) {
                    addSingleEntry();
                } else if (wholeMultivalues) {
                    addWholeEntry();
                } else {
                    addMultipleEntries();
                }
            }
            flushRemaining();
        }

        /**
         * Packs a position that holds a multivalue as one key, see the class javadoc.
         */
        private void addWholeEntry() {
            seenMultivalue = true;
            int marker = groups.length;
            bytes.bytes()[marker / 8] |= (byte) (1 << (marker % 8));
            for (int g = 0; g < groups.length; g++) {
                Group group = groups[g];
                int start = bytes.length();
                bytes.grow(start + Integer.BYTES);
                INT_HANDLE.set(bytes.bytes(), start, group.valueCount);
                bytes.setLength(start + Integer.BYTES);
                for (int v = 0; v < group.valueCount; v++) {
                    if (group.encoder.read(group.valueOffset + v, bytes) == 0) {
                        assert group.valueCount == 1 : "null value in non-singleton list";
                        seenNull = true;
                        bytes.bytes()[g / 8] |= (byte) (1 << (g % 8));
                    }
                }
                group.valueOffset += group.valueCount;
            }
            appendOrdSv(position, Math.toIntExact(hashOrdToGroup(bytesRefHash.add(bytes.bytesRefView()))));
        }

        private void addSingleEntry() {
            if (fillBytesSv(groups, bytes)) {
                seenNull = true;
            }
            appendOrdSv(position, Math.toIntExact(hashOrdToGroup(bytesRefHash.add(bytes.bytesRefView()))));
        }

        private void addMultipleEntries() {
            int g = 0;
            do {
                if (fillBytesMv(groups, g, bytes)) {
                    seenNull = true;
                }
                appendOrdInMv(position, Math.toIntExact(hashOrdToGroup(bytesRefHash.add(bytes.bytesRefView()))));
                g = rewindKeys(groups, bytes);
            } while (g >= 0);
            finishMv();
            for (Group group : groups) {
                group.valueOffset += group.valueCount;
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(super::close, Releasables.wrap(groups));
        }
    }

    @Override
    public ReleasableIterator<IntBlock> lookup(Page page, ByteSizeValue targetBlockSize) {
        return lookup(page, blockFactory, targetBlockSize);
    }

    /**
     * Encodes the probed keys into a scratch buffer of its own rather than {@link #bytes} and probes with
     * {@link BytesRefHashTable#find}, so it doesn't modify the hash and a hash that is no longer
     * added to can be probed from several threads at once. The scratch buffer and the results are made with
     * {@code resultFactory}, so each caller charges its own breaker rather than the one the hash was built on.
     */
    public ReleasableIterator<IntBlock> lookup(Page page, BlockFactory resultFactory, ByteSizeValue targetBlockSize) {
        return lookup(page, resultFactory, targetBlockSize, false);
    }

    /**
     * Like {@link #lookup(Page, BlockFactory, ByteSizeValue)}, but with {@code multivaluesMiss} a position where any key has
     * more than one value is a miss rather than a lookup of every combination of its values. That lets a caller that treats
     * multivalued keys as invalid skip them without copying the key blocks to null them out.
     */
    public ReleasableIterator<IntBlock> lookup(
        Page page,
        BlockFactory resultFactory,
        ByteSizeValue targetBlockSize,
        boolean multivaluesMiss
    ) {
        if (wholeMultivalues) {
            throw new UnsupportedOperationException("lookup isn't supported with whole multivalues");
        }
        if (fixedLongsHash != null) {
            BreakingBytesRefBuilder scratch = new BreakingBytesRefBuilder(
                resultFactory.breaker(),
                "PackedValuesBlockHash.lookup",
                Long.BYTES + 1
            );
            boolean success = false;
            try {
                FixedLongsLookupWork work = new FixedLongsLookupWork(
                    page,
                    resultFactory,
                    targetBlockSize.getBytes(),
                    DEFAULT_BATCH_SIZE,
                    scratch,
                    multivaluesMiss
                );
                success = true;
                return work;
            } finally {
                if (success == false) {
                    scratch.close();
                }
            }
        }
        int fixedKeyLength = batchWork == null ? -1 : batchWork.fixedKeyLength();
        // One byte more than a fixed-width key, because BreakingBytesRefBuilder#grow also grows when the capacity equals the request
        int initialCapacity = fixedKeyLength >= 0 ? fixedKeyLength + 1 : nullTrackingBytes;
        BreakingBytesRefBuilder scratch = new BreakingBytesRefBuilder(
            resultFactory.breaker(),
            "PackedValuesBlockHash.lookup",
            initialCapacity
        );
        boolean success = false;
        try {
            LookupWork work = new LookupWork(page, resultFactory, targetBlockSize.getBytes(), DEFAULT_BATCH_SIZE, scratch, multivaluesMiss);
            success = true;
            return work;
        } finally {
            if (success == false) {
                scratch.close();
            }
        }
    }

    class LookupWork implements ReleasableIterator<IntBlock> {
        private final Group[] groups;
        private final BlockFactory resultFactory;
        private final long targetByteSize;
        private final int positionCount;
        private final BreakingBytesRefBuilder bytes;
        /**
         * Key blocks whose multivalued positions are misses, each referenced until this closes. Empty unless the caller
         * asked for multivalues to miss. These are the raw blocks because the encoders deduplicate values, and a key
         * like {@code [7, 7]} is still multivalued.
         */
        private final Block[] multivaluedKeys;
        private int position;

        LookupWork(
            Page page,
            BlockFactory resultFactory,
            long targetByteSize,
            int batchSize,
            BreakingBytesRefBuilder bytes,
            boolean multivaluesMiss
        ) {
            this.multivaluedKeys = multivaluesMiss ? multivaluedKeys(page) : new Block[0];
            boolean direct = multivaluedKeys.length > 0;
            this.groups = specs.stream().map(s -> new Group(s, page, batchSize, direct)).toArray(Group[]::new);
            this.resultFactory = resultFactory;
            this.positionCount = page.getPositionCount();
            this.targetByteSize = targetByteSize;
            this.bytes = bytes;
            for (Block key : multivaluedKeys) {
                key.incRef();
            }
        }

        @Override
        public boolean hasNext() {
            return position < positionCount;
        }

        @Override
        public IntBlock next() {
            int size = Math.toIntExact(Math.min(positionCount - position, targetByteSize / Integer.BYTES / 2));
            try (IntBlock.Builder ords = resultFactory.newIntBlockBuilder(size)) {
                if (ords.estimatedBytes() > targetByteSize) {
                    throw new IllegalStateException(
                        "initial builder overshot target [" + ords.estimatedBytes() + "] vs [" + targetByteSize + "]"
                    );
                }
                while (position < positionCount && ords.estimatedBytes() < targetByteSize) {
                    // TODO a test where targetByteSize is very small should still make a few rows.
                    boolean singleEntry = startPosition(groups, bytes);
                    if (anyMultivalued(multivaluedKeys, position)) {
                        ords.appendNull();
                        skipValues(groups);
                    } else if (singleEntry) {
                        lookupSingleEntry(ords);
                    } else {
                        lookupMultipleEntries(ords);
                    }
                    position++;
                }
                return ords.build();
            }
        }

        private void lookupSingleEntry(IntBlock.Builder ords) {
            fillBytesSv(groups, bytes);
            long found = bytesRefHash.find(bytes.bytesRefView());
            if (found < 0) {
                ords.appendNull();
            } else {
                ords.appendInt(Math.toIntExact(found));
            }
        }

        private void lookupMultipleEntries(IntBlock.Builder ords) {
            long firstFound = -1;
            boolean began = false;
            int g = 0;
            int count = 0;
            do {
                fillBytesMv(groups, g, bytes);

                // emit ords
                long found = bytesRefHash.find(bytes.bytesRefView());
                if (found >= 0) {
                    if (firstFound < 0) {
                        firstFound = found;
                    } else {
                        if (began == false) {
                            began = true;
                            ords.beginPositionEntry();
                            ords.appendInt(Math.toIntExact(firstFound));
                            count++;
                        }
                        ords.appendInt(Math.toIntExact(found));
                        count++;
                        if (count > Block.MAX_LOOKUP) {
                            // TODO replace this with a warning and break and remove the accepted error from GenerativeRestTest
                            throw new IllegalArgumentException("Found a single entry with " + count + " entries");
                        }
                    }
                }
                g = rewindKeys(groups, bytes);
            } while (g >= 0);
            if (firstFound < 0) {
                ords.appendNull();
            } else if (began) {
                ords.endPositionEntry();
            } else {
                // Only found one value
                ords.appendInt(Math.toIntExact(hashOrdToGroup(firstFound)));
            }
            for (Group group : groups) {
                group.valueOffset += group.valueCount;
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(Releasables.wrap(groups), bytes, Releasables.wrap(multivaluedKeys));
        }
    }

    /**
     * Correctly position all {@code groups}, clear {@code bytes},
     * and position it past the null tracking bytes. Call this before
     * encoding a new position.
     * @return true if this position has only a single ordinal
     */
    private boolean startPosition(Group[] groups, BreakingBytesRefBuilder bytes) {
        boolean singleEntry = true;
        for (Group g : groups) {
            /*
             * Make sure all encoders have encoded the current position and the
             * offsets are queued to its start.
             */
            var encoder = g.encoder;
            g.positionOffset++;
            while (g.positionOffset >= encoder.positionCount()) {
                encoder.encodeNextBatch();
                g.positionOffset = 0;
                g.valueOffset = 0;
            }
            g.valueCount = encoder.valueCount(g.positionOffset);
            singleEntry &= (g.valueCount == 1);
        }
        Arrays.fill(bytes.bytes(), 0, nullTrackingBytes, (byte) 0);
        bytes.setLength(nullTrackingBytes);
        return singleEntry;
    }

    /**
     * Encodes the single value of every group at the current position into {@code bytes}.
     * @return whether any of the values was null
     */
    private boolean fillBytesSv(Group[] groups, BreakingBytesRefBuilder bytes) {
        boolean anyNull = false;
        for (int g = 0; g < groups.length; g++) {
            Group group = groups[g];
            assert group.writtenValues == 0;
            assert group.valueCount == 1;
            if (group.encoder.read(group.valueOffset++, bytes) == 0) {
                anyNull = true;
                int nullByte = g / 8;
                int nullShift = g % 8;
                bytes.bytes()[nullByte] |= (byte) (1 << nullShift);
            }
        }
        padZerosForFixedLengthKey(bytes);
        return anyNull;
    }

    /**
     * Encodes the next combination of a multivalued position, from {@code startingGroup} on, into {@code bytes}.
     * @return whether any of the values was null
     */
    private boolean fillBytesMv(Group[] groups, int startingGroup, BreakingBytesRefBuilder bytes) {
        boolean anyNull = false;
        for (int g = startingGroup; g < groups.length; g++) {
            Group group = groups[g];
            group.bytesStart = bytes.length();
            if (group.encoder.read(group.valueOffset + group.writtenValues, bytes) == 0) {
                assert group.valueCount == 1 : "null value in non-singleton list";
                anyNull = true;
                int nullByte = g / 8;
                int nullShift = g % 8;
                bytes.bytes()[nullByte] |= (byte) (1 << nullShift);
            }
            ++group.writtenValues;
        }
        padZerosForFixedLengthKey(bytes);
        return anyNull;
    }

    private void padZerosForFixedLengthKey(BreakingBytesRefBuilder bytes) {
        if (batchWork == null) {
            return;
        }
        final int keyLength = batchWork.fixedKeyLength();
        if (keyLength < 0) {
            return;
        }
        final int len = bytes.length();
        if (len < keyLength) {
            bytes.grow(keyLength);
            Arrays.fill(bytes.bytes(), len, keyLength, (byte) 0);
            bytes.setLength(keyLength);
        }
    }

    private int rewindKeys(Group[] groups, BreakingBytesRefBuilder bytes) {
        int g = groups.length - 1;
        Group group = groups[g];
        bytes.setLength(group.bytesStart);
        while (group.writtenValues == group.valueCount) {
            group.writtenValues = 0;
            if (g == 0) {
                return -1;
            } else {
                group = groups[--g];
                bytes.setLength(group.bytesStart);
            }
        }
        return g;
    }

    @Override
    public Block[] getKeys(IntVector selected) {
        if (seenMultivalue) {
            throw new UnsupportedOperationException("keys holding a whole multivalue can't be read back");
        }
        if (fixedLongsHash != null) {
            return fixedWork.getKeys(selected, seenNull || fixedLongsHash.seenNull());
        }
        if (batchWork != null && seenNull == false) {
            return batchWork.getNonNullKeys(selected, bytesRefHash, blockFactory);
        }
        return getKeysWithNulls(selected);
    }

    private Block[] getKeysWithNulls(IntVector selected) {
        int positions = selected.getPositionCount();
        BatchEncoder.Decoder[] decoders = new BatchEncoder.Decoder[specs.size()];
        Block.Builder[] builders = new Block.Builder[specs.size()];
        try {
            for (int g = 0; g < builders.length; g++) {
                ElementType elementType = specs.get(g).elementType();
                decoders[g] = BatchEncoder.decoder(elementType);
                builders[g] = elementType.newBlockBuilder(positions, blockFactory);
            }

            int batchSize = Math.min(100, positions);
            BytesRef[] values = new BytesRef[batchSize];
            BytesRef[] nulls = new BytesRef[batchSize];
            for (int b = 0; b < batchSize; b++) {
                values[b] = new BytesRef();
                nulls[b] = new BytesRef();
                nulls[b].length = nullTrackingBytes;
            }
            int offset = 0;
            for (int i = 0; i < positions; i++) {
                int groupId = selected.getInt(i);
                values[offset] = bytesRefHash.get(groupId, values[offset]);

                // Reference the null bytes in the nulls array and values in the values
                nulls[offset].bytes = values[offset].bytes;
                nulls[offset].offset = values[offset].offset;
                values[offset].offset += nullTrackingBytes;
                values[offset].length -= nullTrackingBytes;

                offset++;
                if (offset == batchSize) {
                    readKeys(decoders, builders, nulls, values, offset);
                    offset = 0;
                }
            }
            if (offset > 0) {
                readKeys(decoders, builders, nulls, values, offset);
            }
            return Block.Builder.buildAll(builders);
        } finally {
            Releasables.closeExpectNoException(builders);
        }
    }

    private void readKeys(BatchEncoder.Decoder[] decoders, Block.Builder[] builders, BytesRef[] nulls, BytesRef[] values, int count) {
        for (int g = 0; g < builders.length; g++) {
            int nullByte = g / 8;
            int nullShift = g % 8;
            byte nullTest = (byte) (1 << nullShift);
            BatchEncoder.IsNull isNull = offset -> {
                BytesRef n = nulls[offset];
                return (n.bytes[n.offset + nullByte] & nullTest) != 0;
            };
            decoders[g].decode(builders[g], isNull, values, count);
        }
    }

    @Override
    public IntVector nonEmpty() {
        return blockFactory.newIntRangeVector(0, numKeys());
    }

    @Override
    public int numKeys() {
        return Math.toIntExact(fixedLongsHash != null ? fixedLongsHash.size() : bytesRefHash.size());
    }

    @Override
    public long estimatedBytesForPartitioning() {
        if (fixedLongsHash != null) {
            return fixedLongsHash.estimatedBytesForPartitioning();
        }
        return estimatedKeyBytes(bytesRefHash.getBytesRefs());
    }

    @Override
    public BitArray seenGroupIds(BigArrays bigArrays) {
        return new SeenGroupIds.Range(0, numKeys()).seenGroupIds(bigArrays);
    }

    @Override
    public void ensureCapacity(int size) {
        if (fixedLongsHash != null) {
            fixedLongsHash.ensureCapacity(size);
        } else if (bytesRefHash instanceof BytesRefSwissHash swiss) {
            swiss.ensureCapacity(size);
        }
    }

    @Override
    public void clear() {
        seenNull = false;
        if (fixedLongsHash != null) {
            fixedLongsHash.clear();
        } else {
            bytesRefHash.clear();
        }
    }

    private record PartitionedHashKeysWithSeenNull(PartitionedHashKeys delegate, boolean seenNull) implements PartitionedHashKeys {
        @Override
        public int keysInPartition(int partition) {
            return delegate.keysInPartition(partition);
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            delegate.releasePartition(breaker, partition);
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            delegate.releaseAll(breaker);
        }
    }

    @Override
    public PartitionedHashTable.PartitionedHashKeys splitPartition(
        CircuitBreaker breaker,
        PartitionedHashTable.PartitionSplitter partitionSplitter
    ) {
        if (fixedLongsHash != null) {
            PartitionedHashKeys keys = fixedLongsHash.splitPartition(breaker, partitionSplitter);
            return new PartitionedHashKeysWithSeenNull(keys, seenNull || fixedLongsHash.seenNull());
        }
        if (bytesRefHash instanceof BytesRefSwissHash swiss) {
            PartitionedHashKeys keys = swiss.splitPartition(breaker, partitionSplitter);
            return new PartitionedHashKeysWithSeenNull(keys, seenNull);
        }
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
    }

    @Override
    public boolean combinePartition(PartitionedHashTable.PartitionedHashKeys keys, int partitionIndex, int[] resultIds) {
        if (fixedLongsHash != null) {
            PartitionedHashKeysWithSeenNull withSeenNull = (PartitionedHashKeysWithSeenNull) keys;
            seenNull |= withSeenNull.seenNull;
            return fixedLongsHash.combinePartition(withSeenNull.delegate, partitionIndex, resultIds);
        }
        if (bytesRefHash instanceof BytesRefSwissHash swiss) {
            PartitionedHashKeysWithSeenNull withSeenNull = (PartitionedHashKeysWithSeenNull) keys;
            seenNull |= withSeenNull.seenNull;
            return swiss.combinePartition(withSeenNull.delegate, partitionIndex, resultIds);
        }
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
    }

    @Override
    public void close() {
        Releasables.close(fixedLongsHash, fixedWork, bytesRefHash, bytes, batchWork);
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        b.append("PackedValuesBlockHash{groups=[");
        for (int i = 0; i < specs.size(); i++) {
            if (i > 0) {
                b.append(", ");
            }
            GroupSpec spec = specs.get(i);
            b.append(spec.channel()).append(':').append(spec.elementType());
        }
        final long entries = fixedLongsHash != null ? fixedLongsHash.size() : bytesRefHash.size();
        final long ramBytes = fixedLongsHash != null ? fixedLongsHash.ramBytesUsed() : bytesRefHash.ramBytesUsed();
        b.append("], entries=").append(entries);
        b.append(", size=").append(ByteSizeValue.ofBytes(ramBytes));
        return b.append("}").toString();
    }

    private static int elementSize(ElementType type) {
        // Exhaustive so a new element type does not compile until this hash decides whether its width is fixed.
        // Negative means variable width. Only BYTES_REF is actually encoded on that path.
        return switch (type) {
            case NULL -> 0;
            case BOOLEAN -> 1;
            case INT -> Integer.BYTES;
            case LONG, DOUBLE -> Long.BYTES;
            case BYTES_REF, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                DOUBLE_RANGE -> -1;
        };
    }

    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.nativeOrder());
    private static final VarHandle DOUBLE_HANDLE = MethodHandles.byteArrayViewVarHandle(double[].class, ByteOrder.nativeOrder());

    /**
     * Approximate shallow size of a {@link BytesRef} object: object header + {@code byte[]} reference + 2 ints.
     * Used only for breaker accounting; precision matches the rest of this class's manual byte counting.
     */
    private static final long BYTES_REF_SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(BytesRef.class);

    /** Emit one batch's worth of group ids through {@code addInput}. */
    static void emitBatch(
        BlockFactory blockFactory,
        GroupingAggregatorFunction.AddInput addInput,
        int[] groupIds,
        int positionOffset,
        int emitSize
    ) {
        try (var groupIdsVec = blockFactory.newIntArrayVector(groupIds, emitSize)) {
            addInput.add(positionOffset, groupIdsVec);
        }
    }

    /**
     * Bulk-path worker for all-vector pages. One of two implementations is selected per
     * {@link PackedValuesBlockHash} instance, so calls dispatch monomorphically.
     */
    private sealed interface BatchWork extends Releasable permits FixedWidthBatchWork, VariableWidthBatchWork {

        /** Whether {@link #bulkAdd} packs a position where a key column holds no value. */
        default boolean supportsNulls() {
            return false;
        }

        void bulkAdd(Page page, GroupingAggregatorFunction.AddInput addInput);

        Block[] getNonNullKeys(IntVector selected, BytesRefHashTable hash, BlockFactory blockFactory);

        /** Fixed encoded key length in bytes, or {@code -1} if rows have variable length. */
        int fixedKeyLength();
    }

    private static final class FixedWidthBatchWork implements BatchWork {
        private static final int BATCH_SIZE = 128;
        private final PrefetchBarrier prefetchBarrier = new PrefetchBarrier();
        final int[] offsets;
        final int keyLength;
        final byte[] keys;
        final long[] hashes;
        final int[] groupIds;
        private final int emitBatchSize;
        private final BytesRefSwissHash swiss;

        private final BlockFactory blockFactory;
        private final List<GroupSpec> specs;
        /** Per-page resolved vectors, refreshed once at the top of {@link #bulkAdd} so {@link #fillKeys} doesn't refetch per chunk. */
        private final Vector[] vectors;
        private long usedBytes;

        FixedWidthBatchWork(
            BytesRefSwissHash swiss,
            int[] offsets,
            int keyLength,
            int emitBatchSize,
            BlockFactory blockFactory,
            List<GroupSpec> specs
        ) {
            this.swiss = swiss;
            this.offsets = offsets;
            this.keyLength = keyLength;
            this.blockFactory = blockFactory;
            this.specs = specs;
            this.usedBytes = (long) BATCH_SIZE * keyLength + (long) emitBatchSize * Integer.BYTES + (long) BATCH_SIZE * Long.BYTES
                + (long) specs.size() * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            blockFactory.adjustBreaker(usedBytes);
            this.keys = new byte[BATCH_SIZE * keyLength];
            this.hashes = new long[BATCH_SIZE];
            this.groupIds = new int[emitBatchSize];
            this.vectors = new Vector[specs.size()];
            this.emitBatchSize = emitBatchSize;
        }

        @Override
        public int fixedKeyLength() {
            return keyLength;
        }

        @Override
        public void bulkAdd(Page page, GroupingAggregatorFunction.AddInput addInput) {
            int positionCount = page.getPositionCount();
            int positionOffset = 0;
            final BytesRef key = new BytesRef();
            key.bytes = keys;
            key.length = keyLength;
            int dummy = 0;
            for (int g = 0; g < specs.size(); g++) {
                vectors[g] = page.getBlock(specs.get(g).channel()).asVector();
            }
            try {
                while (positionOffset < positionCount) {
                    final int emitSize = Math.min(emitBatchSize, positionCount - positionOffset);
                    int batchOffset = 0;
                    while (batchOffset < emitSize) {
                        final int chunkSize = Math.min(BATCH_SIZE, emitSize - batchOffset);
                        fillKeys(positionOffset + batchOffset, chunkSize);
                        if (swiss.shouldPrefetch()) {
                            for (int i = 0; i < chunkSize; i++) {
                                hashes[i] = BytesRefSwissHash.hash64(keys, i * keyLength, keyLength);
                                dummy ^= swiss.prefetch(hashes[i]);
                            }
                            for (int i = 0; i < chunkSize; i++) {
                                key.offset = i * keyLength;
                                long id = swiss.addWithHash(key, hashes[i]);
                                groupIds[batchOffset + i] = Math.toIntExact(hashOrdToGroup(id));
                            }
                        } else {
                            for (int i = 0; i < chunkSize; i++) {
                                key.offset = i * keyLength;
                                long id = swiss.add(key);
                                groupIds[batchOffset + i] = Math.toIntExact(hashOrdToGroup(id));
                            }
                        }
                        batchOffset += chunkSize;
                    }
                    emitBatch(blockFactory, addInput, groupIds, positionOffset, emitSize);
                    positionOffset += emitSize;
                }
                prefetchBarrier.consume(dummy);
            } finally {
                // Don't keep the page reachable after it's released.
                Arrays.fill(vectors, null);
            }
        }

        private void fillKeys(int positionOffset, int batchSize) {
            for (int g = 0; g < specs.size(); g++) {
                final int offset = offsets[g];
                final Vector vector = vectors[g];
                switch (specs.get(g).elementType()) {
                    case LONG -> {
                        LongVector longVector = (LongVector) vector;
                        for (int i = 0; i < batchSize; i++) {
                            LONG_HANDLE.set(keys, i * keyLength + offset, longVector.getLong(positionOffset + i));
                        }
                    }
                    case INT -> {
                        IntVector intVector = (IntVector) vector;
                        for (int i = 0; i < batchSize; i++) {
                            INT_HANDLE.set(keys, i * keyLength + offset, intVector.getInt(positionOffset + i));
                        }
                    }
                    case DOUBLE -> {
                        DoubleVector doubleVector = (DoubleVector) vector;
                        for (int i = 0; i < batchSize; i++) {
                            DOUBLE_HANDLE.set(keys, i * keyLength + offset, doubleVector.getDouble(positionOffset + i));
                        }
                    }
                    case BOOLEAN -> {
                        BooleanVector booleanVector = (BooleanVector) vector;
                        for (int i = 0; i < batchSize; i++) {
                            keys[i * keyLength + offset] = booleanVector.getBoolean(positionOffset + i) ? (byte) 1 : (byte) 0;
                        }
                    }
                    // case null makes this an exhaustive switch. Without it, a new element type still compiles and skips this path.
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                        LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                }
            }
        }

        @Override
        public Block[] getNonNullKeys(IntVector selected, BytesRefHashTable hash, BlockFactory blockFactory) {
            final int positions = selected.getPositionCount();
            final Block.Builder[] builders = new Block.Builder[specs.size()];
            final BytesRef[] bytes = new BytesRef[BATCH_SIZE];
            for (int i = 0; i < BATCH_SIZE; i++) {
                bytes[i] = new BytesRef();
            }
            try {
                for (int g = 0; g < builders.length; g++) {
                    builders[g] = specs.get(g).elementType().newBlockBuilder(positions, blockFactory);
                }
                for (int p = 0; p < positions; p += BATCH_SIZE) {
                    final int batchSize = Math.min(BATCH_SIZE, positions - p);
                    for (int r = 0; r < batchSize; r++) {
                        hash.get(selected.getInt(p + r), bytes[r]);
                    }
                    for (int g = 0; g < specs.size(); g++) {
                        final int columnOffset = offsets[g];
                        switch (specs.get(g).elementType()) {
                            case LONG -> {
                                var b = (LongBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    b.appendLong((long) LONG_HANDLE.get(bytes[r].bytes, bytes[r].offset + columnOffset));
                                }
                            }
                            case INT -> {
                                var b = (IntBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    b.appendInt((int) INT_HANDLE.get(bytes[r].bytes, bytes[r].offset + columnOffset));
                                }
                            }
                            case DOUBLE -> {
                                var b = (DoubleBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    b.appendDouble((double) DOUBLE_HANDLE.get(bytes[r].bytes, bytes[r].offset + columnOffset));
                                }
                            }
                            case BOOLEAN -> {
                                var b = (BooleanBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    b.appendBoolean(bytes[r].bytes[bytes[r].offset + columnOffset] != 0);
                                }
                            }
                            // case null makes this an exhaustive switch. Without it, a new element type still compiles and skips this path.
                            case null -> throw new NullPointerException("element type must not be null");
                            case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                                LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException(
                                    "unsupported type: " + specs.get(g).elementType()
                                );
                        }
                    }
                }
                return Block.Builder.buildAll(builders);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        @Override
        public void close() {
            final long bytes = usedBytes;
            usedBytes = 0;
            blockFactory.adjustBreaker(-bytes);
            prefetchBarrier.flush();
        }
    }

    /**
     * Bulk path for vector pages where at least one column is {@code BYTES_REF}.
     *
     * <p>Per batch: collect per-row encoded sizes, materialize one flat {@code keyBuf}
     * laid out as {@code [nullTrackingBytes | col0 | col1 | ... | colN]} per row,
     * then hash + insert. The encoding mirrors the slow path's {@link BatchEncoder}
     * layout so keys produced here are byte-identical to keys produced by
     * {@link AddWork} — that's what lets {@link #getKeys} mix bulk-built keys with
     * slow-path keys without re-encoding.
     *
     * <p>For fixed-width columns each row contributes a constant number of bytes;
     * for {@code BYTES_REF} columns each row contributes a 4-byte length prefix
     * followed by the value bytes. A soft per-chunk cap of {@value #CHUNK_SOFT_CAP}
     * bytes bounds {@link #keyBuf} on typical workloads while still giving
     * adversarial single oversized rows a chunk of their own.
     */
    private static final class VariableWidthBatchWork implements BatchWork {
        private static final int BATCH_SIZE = 128;
        private static final int INITIAL_KEY_BUF = 8 * 1024;
        private static final int CHUNK_SOFT_CAP = 256 * 1024;

        private final PrefetchBarrier prefetchBarrier = new PrefetchBarrier();
        private final BytesRefSwissHash swiss;
        private final BlockFactory blockFactory;
        private final List<GroupSpec> specs;
        private final int emitBatchSize;
        private final int nullTrackingBytes;

        /**
         * Spec indices of the {@code BYTES_REF} columns, in spec order. Lets the per-row sizing loop
         * iterate only over variable-width columns and index directly into {@link #vectors}.
         */
        private final int[] bytesRefSpecIdx;

        /**
         * Inverse of {@link #bytesRefSpecIdx}: maps each spec index to its position in the
         * {@code BYTES_REF} cache, or {@code -1} for non-{@code BYTES_REF} specs. Lets
         * {@link #serializeColumns} look up the cached {@link BytesRef} for the current spec
         * without a running counter.
         */
        private final int[] gToBytesRefIdx;

        /**
         * Constant per-row contribution: {@link #nullTrackingBytes} + sum of fixed-width column sizes
         * + {@code Integer.BYTES} length prefix per {@code BYTES_REF} column. Only the variable-length
         * value bytes are added per row.
         */
        private final int fixedRowBase;

        /**
         * Per-chunk key slices: {@code rowKeys[i].bytes} points at {@link #keyBuf} and
         * {@code offset}/{@code length} delimit the serialized bytes for row {@code i}.
         * Set by {@link #collectRowSizes} (offset + length) and refreshed after every
         * {@link #ensureKeyBuf} call (bytes pointer, which may change on reallocation).
         */
        private final BytesRef[] rowKeys;
        private final long[] hashes;
        private final int[] groupIds;
        /** Per-page resolved vectors, refreshed once at the top of {@link #bulkAdd}. */
        private final Vector[] vectors;
        /**
         * Same contents as {@link #vectors} restricted to {@code BYTES_REF} columns, in
         * {@link #bytesRefSpecIdx} order. Refreshed at the top of {@link #bulkAdd} so the
         * sizing/serialize loops don't pay a {@code (BytesRefVector)} cast per row.
         */
        private final BytesRefVector[] brVectors;
        /**
         * Per-chunk cache of {@code BYTES_REF} values, indexed as {@code [bytesRefIdx][rowInChunk]}.
         * Populated in {@link #collectRowSizes} (where each value is read once) and consumed in
         * {@link #serializeColumns}, avoiding a second {@code getBytesRef} call per row. Created by the first
         * {@link #bulkAdd}, as a hash with many key columns may never take this path.
         */
        private BytesRef[][] bytesRefCache;

        private byte[] keyBuf;
        private long usedBytes;

        /** The block of each key column the page holds no vector for, by spec index, and null for the rest. */
        private final Block[] nullableBlocks;
        /** Whether any key column of the page arrived without a vector. */
        private boolean anyNullable;
        /** Which columns hold no value at row {@code i} of the chunk, as bits by spec index. */
        private final long[] rowNulls;
        /** The bytes a column adds to {@link #fixedRowBase}, which a row holding no value there does not pay. */
        private final int[] fixedContribution;
        private final boolean runCombineEnabled;
        private final byte[] runHeadIdx;
        private final int[] runHeadPos;
        private final int[] runHeadGroupIds;
        private final IntVector[] brOrdVectors;
        private final int[] prevOrds;
        private int lastUniqueCount;

        VariableWidthBatchWork(
            BytesRefSwissHash swiss,
            int emitBatchSize,
            BlockFactory blockFactory,
            List<GroupSpec> specs,
            int nullTrackingBytes,
            boolean runCombineEnabled
        ) {
            this.swiss = swiss;
            this.blockFactory = blockFactory;
            this.specs = specs;
            this.emitBatchSize = emitBatchSize;
            this.nullTrackingBytes = nullTrackingBytes;
            this.runCombineEnabled = runCombineEnabled;
            this.gToBytesRefIdx = new int[specs.size()];
            this.fixedContribution = new int[specs.size()];
            int rowBase = nullTrackingBytes;
            int brCount = 0;
            for (int g = 0; g < specs.size(); g++) {
                int cs = elementSize(specs.get(g).elementType());
                if (cs >= 0) {
                    rowBase += cs;
                    this.gToBytesRefIdx[g] = -1;
                    this.fixedContribution[g] = cs;
                } else {
                    rowBase += Integer.BYTES;
                    this.gToBytesRefIdx[g] = brCount++;
                    this.fixedContribution[g] = Integer.BYTES;
                }
            }
            this.fixedRowBase = rowBase;
            this.nullableBlocks = new Block[specs.size()];
            this.rowNulls = new long[BATCH_SIZE];
            this.bytesRefSpecIdx = new int[brCount];
            for (int g = 0, b = 0; g < specs.size(); g++) {
                if (specs.get(g).elementType() == ElementType.BYTES_REF) {
                    bytesRefSpecIdx[b++] = g;
                }
            }
            // Approximate accounting:
            // emitBatchSize + gToBytesRefIdx(specs.size()) + fixedContribution(specs.size()) ints
            // + hashes(BATCH_SIZE) + rowNulls(BATCH_SIZE) longs + rowKeys(BATCH_SIZE) BytesRef objects
            // + keyBuf
            // + rowKeys(BATCH_SIZE) + vectors(specs.size()) + nullableBlocks(specs.size()) + brVectors(brCount) refs
            final long refBytes = (long) (BATCH_SIZE + 2 * specs.size() + brCount) * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            final long runCombineBytes = runCombineEnabled
                ? BATCH_SIZE + (long) BATCH_SIZE * 2L * Integer.BYTES + (long) brCount * (RamUsageEstimator.NUM_BYTES_OBJECT_REF
                    + Integer.BYTES)
                : 0L;
            final long fixedBytes = (long) (emitBatchSize + 2 * specs.size()) * Integer.BYTES + (long) BATCH_SIZE * (2 * Long.BYTES
                + BYTES_REF_SHALLOW_BYTES) + INITIAL_KEY_BUF + refBytes + runCombineBytes;
            blockFactory.adjustBreaker(fixedBytes);
            this.usedBytes = fixedBytes;
            boolean success = false;
            try {
                this.rowKeys = new BytesRef[BATCH_SIZE];
                for (int i = 0; i < BATCH_SIZE; i++) {
                    this.rowKeys[i] = new BytesRef();
                }
                this.hashes = new long[BATCH_SIZE];
                this.groupIds = new int[emitBatchSize];
                this.keyBuf = new byte[INITIAL_KEY_BUF];
                this.vectors = new Vector[specs.size()];
                this.brVectors = new BytesRefVector[brCount];
                if (runCombineEnabled) {
                    this.runHeadIdx = new byte[BATCH_SIZE];
                    this.runHeadPos = new int[BATCH_SIZE];
                    this.runHeadGroupIds = new int[BATCH_SIZE];
                    this.brOrdVectors = new IntVector[brCount];
                    this.prevOrds = new int[brCount];
                } else {
                    this.runHeadIdx = null;
                    this.runHeadPos = null;
                    this.runHeadGroupIds = null;
                    this.brOrdVectors = null;
                    this.prevOrds = null;
                }
                success = true;
            } finally {
                if (success == false) {
                    blockFactory.adjustBreaker(-fixedBytes);
                    this.usedBytes = 0;
                }
            }
        }

        @Override
        public int fixedKeyLength() {
            return -1;
        }

        @Override
        public boolean supportsNulls() {
            // One bit a column in rowNulls, so a key wider than a long's bits packs through the encoders instead.
            return specs.size() <= Long.SIZE;
        }

        @Override
        public void bulkAdd(Page page, GroupingAggregatorFunction.AddInput addInput) {
            final int positionCount = page.getPositionCount();
            int positionOffset = 0;
            final int[] cursors = new int[BATCH_SIZE];
            int dummy = 0;
            ensureBytesRefCache();
            anyNullable = false;
            for (int g = 0; g < specs.size(); g++) {
                final Block block = page.getBlock(specs.get(g).channel());
                vectors[g] = block.asVector();
                nullableBlocks[g] = vectors[g] == null ? block : null;
                anyNullable |= vectors[g] == null;
            }
            for (int b = 0; b < brVectors.length; b++) {
                final BytesRefVector brv = (BytesRefVector) vectors[bytesRefSpecIdx[b]];
                brVectors[b] = brv;
                if (runCombineEnabled) {
                    brOrdVectors[b] = brv instanceof OrdinalBytesRefVector ov ? ov.getOrdinalsVector() : null;
                }
            }
            try {
                while (positionOffset < positionCount) {
                    final int emitSize = Math.min(emitBatchSize, positionCount - positionOffset);
                    int batchOffset = 0;
                    while (batchOffset < emitSize) {
                        final int requested = Math.min(BATCH_SIZE, emitSize - batchOffset);
                        final int absPos = positionOffset + batchOffset;
                        final int chunkSize;
                        final int unique;
                        if (runCombineEnabled && requested > 1 && cheapColumnHasRepeats(absPos, requested)) {
                            chunkSize = collectRunHeads(absPos, requested);
                            unique = lastUniqueCount;
                        } else {
                            chunkSize = collectRowSizes(absPos, requested);
                            unique = chunkSize;
                        }
                        ensureKeyBuf(rowKeys[unique - 1].offset + rowKeys[unique - 1].length);
                        for (int i = 0; i < unique; i++) {
                            rowKeys[i].bytes = keyBuf;
                        }
                        if (unique < chunkSize) {
                            serializeRunHeads(unique, cursors);
                            if (swiss.shouldPrefetch()) {
                                for (int i = 0; i < unique; i++) {
                                    hashes[i] = BytesRefSwissHash.hash64(rowKeys[i]);
                                    dummy ^= swiss.prefetch(hashes[i]);
                                }
                                for (int i = 0; i < unique; i++) {
                                    long id = swiss.addWithHash(rowKeys[i], hashes[i]);
                                    runHeadGroupIds[i] = Math.toIntExact(hashOrdToGroup(id));
                                }
                            } else {
                                for (int i = 0; i < unique; i++) {
                                    long id = swiss.add(rowKeys[i]);
                                    runHeadGroupIds[i] = Math.toIntExact(hashOrdToGroup(id));
                                }
                            }
                            for (int i = 0; i < chunkSize; i++) {
                                groupIds[batchOffset + i] = runHeadGroupIds[runHeadIdx[i]];
                            }
                        } else {
                            serializeColumns(absPos, chunkSize, cursors);
                            if (swiss.shouldPrefetch()) {
                                for (int i = 0; i < chunkSize; i++) {
                                    hashes[i] = BytesRefSwissHash.hash64(rowKeys[i]);
                                    dummy ^= swiss.prefetch(hashes[i]);
                                }
                                for (int i = 0; i < chunkSize; i++) {
                                    long id = swiss.addWithHash(rowKeys[i], hashes[i]);
                                    groupIds[batchOffset + i] = Math.toIntExact(hashOrdToGroup(id));
                                }
                            } else {
                                for (int i = 0; i < chunkSize; i++) {
                                    long id = swiss.add(rowKeys[i]);
                                    groupIds[batchOffset + i] = Math.toIntExact(hashOrdToGroup(id));
                                }
                            }
                        }
                        batchOffset += chunkSize;
                    }
                    emitBatch(blockFactory, addInput, groupIds, positionOffset, emitSize);
                    positionOffset += emitSize;
                }
                prefetchBarrier.consume(dummy);
            } finally {
                // Don't keep the page reachable after it's released.
                Arrays.fill(vectors, null);
                Arrays.fill(nullableBlocks, null);
                Arrays.fill(brVectors, null);
                if (brOrdVectors != null) {
                    Arrays.fill(brOrdVectors, null);
                }
            }
        }

        private boolean cheapColumnHasRepeats(int absPos, int requested) {
            final int probeEnd = Math.min(requested, 64);
            for (int g = 0; g < specs.size(); g++) {
                final Vector vector = vectors[g];
                if (vector == null) {
                    continue;
                }
                final int repeats = switch (specs.get(g).elementType()) {
                    case LONG -> {
                        final LongVector lv = (LongVector) vector;
                        long prev = lv.getLong(absPos);
                        int r = 0;
                        for (int i = 1; i < probeEnd; i++) {
                            final long cur = lv.getLong(absPos + i);
                            if (cur == prev) {
                                r++;
                                if (r >= 4) {
                                    yield r;
                                }
                            }
                            prev = cur;
                        }
                        yield r;
                    }
                    case INT -> {
                        final IntVector iv = (IntVector) vector;
                        int prev = iv.getInt(absPos);
                        int r = 0;
                        for (int i = 1; i < probeEnd; i++) {
                            final int cur = iv.getInt(absPos + i);
                            if (cur == prev) {
                                r++;
                                if (r >= 4) {
                                    yield r;
                                }
                            }
                            prev = cur;
                        }
                        yield r;
                    }
                    case BYTES_REF -> {
                        final IntVector ordVec = brOrdVectors[gToBytesRefIdx[g]];
                        if (ordVec == null) {
                            yield -1;
                        }
                        int prev = ordVec.getInt(absPos);
                        int r = 0;
                        for (int i = 1; i < probeEnd; i++) {
                            final int cur = ordVec.getInt(absPos + i);
                            if (cur == prev) {
                                r++;
                                if (r >= 4) {
                                    yield r;
                                }
                            }
                            prev = cur;
                        }
                        yield r;
                    }
                    case DOUBLE, BOOLEAN -> -1;
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                        DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                };
                if (repeats >= 0) {
                    return repeats >= (probeEnd < 64 ? 1 : 4);
                }
            }
            return true;
        }

        private long computeRowNulls(int position) {
            if (anyNullable == false) {
                return 0L;
            }
            long nulls = 0L;
            for (int g = 0; g < nullableBlocks.length; g++) {
                final Block block = nullableBlocks[g];
                if (block != null && block.isNull(position)) {
                    nulls |= 1L << g;
                }
            }
            return nulls;
        }

        private int computeFixedSize(long nulls) {
            if (anyNullable == false) {
                return fixedRowBase;
            }
            int sz = fixedRowBase;
            long remaining = nulls;
            while (remaining != 0) {
                final int g = Long.numberOfTrailingZeros(remaining);
                sz -= fixedContribution[g];
                remaining &= remaining - 1;
            }
            return sz;
        }

        private BytesRef readBytesRefForColumn(int b, int position, int slot) {
            final BytesRefVector brv = brVectors[b];
            final BytesRef br;
            if (brv != null) {
                br = brv.getBytesRef(position, bytesRefCache[b][slot]);
            } else {
                final BytesRefBlock brBlock = (BytesRefBlock) nullableBlocks[bytesRefSpecIdx[b]];
                br = brBlock.getBytesRef(brBlock.getFirstValueIndex(position), bytesRefCache[b][slot]);
            }
            bytesRefCache[b][slot] = br;
            return br;
        }

        private boolean columnEquals(int g, int pos, int prevPos, int u) {
            final Vector vector = vectors[g];
            if (vector == null) {
                final Block block = nullableBlocks[g];
                final int idx = block.getFirstValueIndex(pos);
                final int prevIdx = block.getFirstValueIndex(prevPos);
                return switch (specs.get(g).elementType()) {
                    case LONG -> ((LongBlock) block).getLong(idx) == ((LongBlock) block).getLong(prevIdx);
                    case INT -> ((IntBlock) block).getInt(idx) == ((IntBlock) block).getInt(prevIdx);
                    case DOUBLE -> Double.doubleToRawLongBits(((DoubleBlock) block).getDouble(idx)) == Double.doubleToRawLongBits(
                        ((DoubleBlock) block).getDouble(prevIdx)
                    );
                    case BOOLEAN -> ((BooleanBlock) block).getBoolean(idx) == ((BooleanBlock) block).getBoolean(prevIdx);
                    case BYTES_REF -> {
                        final int b = gToBytesRefIdx[g];
                        final BytesRef cur = readBytesRefForColumn(b, pos, u);
                        final BytesRef prev = bytesRefCache[b][u - 1];
                        yield cur.length == prev.length
                            && Arrays.equals(
                                cur.bytes,
                                cur.offset,
                                cur.offset + cur.length,
                                prev.bytes,
                                prev.offset,
                                prev.offset + prev.length
                            );
                    }
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                        DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                };
            }
            return switch (specs.get(g).elementType()) {
                case LONG -> {
                    final LongVector lv = (LongVector) vector;
                    yield lv.getLong(pos) == lv.getLong(prevPos);
                }
                case INT -> {
                    final IntVector iv = (IntVector) vector;
                    yield iv.getInt(pos) == iv.getInt(prevPos);
                }
                case DOUBLE -> {
                    final DoubleVector dv = (DoubleVector) vector;
                    yield Double.doubleToRawLongBits(dv.getDouble(pos)) == Double.doubleToRawLongBits(dv.getDouble(prevPos));
                }
                case BOOLEAN -> {
                    final BooleanVector bv = (BooleanVector) vector;
                    yield bv.getBoolean(pos) == bv.getBoolean(prevPos);
                }
                case BYTES_REF -> {
                    final int b = gToBytesRefIdx[g];
                    final IntVector ordVec = brOrdVectors[b];
                    if (ordVec != null) {
                        yield ordVec.getInt(pos) == prevOrds[b];
                    }
                    final BytesRef cur = readBytesRefForColumn(b, pos, u);
                    final BytesRef prev = bytesRefCache[b][u - 1];
                    yield cur.length == prev.length
                        && Arrays.equals(
                            cur.bytes,
                            cur.offset,
                            cur.offset + cur.length,
                            prev.bytes,
                            prev.offset,
                            prev.offset + prev.length
                        );
                }
                case null -> throw new NullPointerException("element type must not be null");
                case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                    DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
            };
        }

        private int collectRunHeads(int positionOffset, int requested) {
            final int brCount = brVectors.length;
            final int specCount = specs.size();

            // Row 0 seeds the first run head.
            long prevNulls = computeRowNulls(positionOffset);
            rowNulls[0] = prevNulls;
            int sz0 = computeFixedSize(prevNulls);
            for (int b = 0; b < brCount; b++) {
                final int g = bytesRefSpecIdx[b];
                if (anyNullable && (prevNulls & (1L << g)) != 0) {
                    continue;
                }
                final BytesRef br = readBytesRefForColumn(b, positionOffset, 0);
                sz0 += br.length;
                if (brOrdVectors[b] != null) {
                    prevOrds[b] = brOrdVectors[b].getInt(positionOffset);
                }
            }
            rowKeys[0].offset = 0;
            rowKeys[0].length = sz0;
            runHeadPos[0] = positionOffset;
            runHeadIdx[0] = 0;
            int prevPos = positionOffset;
            int offset = sz0;
            int u = 1;
            int rows = 1;
            boolean combining = true;

            for (int i = 1; i < requested; i++) {
                if (combining && i == 64 && (i - u) < 4) {
                    combining = false;
                }
                final int pos = positionOffset + i;
                final long curNulls = computeRowNulls(pos);
                boolean same = combining && curNulls == prevNulls;
                int nextBrToFetch = 0;
                if (same) {
                    for (int g = 0; g < specCount; g++) {
                        if (anyNullable && (curNulls & (1L << g)) != 0) {
                            continue;
                        }
                        final boolean eq = columnEquals(g, pos, prevPos, u);
                        final int b = gToBytesRefIdx[g];
                        if (b >= 0 && brOrdVectors[b] == null) {
                            nextBrToFetch = b + 1;
                        }
                        if (eq == false) {
                            same = false;
                            break;
                        }
                    }
                }
                if (same) {
                    runHeadIdx[i] = (byte) (u - 1);
                    rows++;
                    continue;
                }
                int sz = computeFixedSize(curNulls);
                for (int b = 0; b < brCount; b++) {
                    final int g = bytesRefSpecIdx[b];
                    if (anyNullable && (curNulls & (1L << g)) != 0) {
                        continue;
                    }
                    final BytesRef br;
                    if (brOrdVectors[b] != null) {
                        br = readBytesRefForColumn(b, pos, u);
                        prevOrds[b] = brOrdVectors[b].getInt(pos);
                    } else if (b >= nextBrToFetch) {
                        br = readBytesRefForColumn(b, pos, u);
                    } else {
                        br = bytesRefCache[b][u];
                    }
                    sz += br.length;
                }
                if (offset + sz > CHUNK_SOFT_CAP) {
                    break;
                }
                rowNulls[u] = curNulls;
                prevNulls = curNulls;
                rowKeys[u].offset = offset;
                rowKeys[u].length = sz;
                runHeadPos[u] = pos;
                prevPos = pos;
                runHeadIdx[i] = (byte) u;
                offset += sz;
                u++;
                rows++;
            }
            lastUniqueCount = u;
            return rows;
        }

        private void serializeRunHeads(int rows, int[] cursors) {
            if (anyNullable) {
                for (int i = 0; i < rows; i++) {
                    final int o = rowKeys[i].offset;
                    for (int b = 0; b < nullTrackingBytes; b++) {
                        keyBuf[o + b] = b < Long.BYTES ? (byte) (rowNulls[i] >>> (b * Byte.SIZE)) : 0;
                    }
                    cursors[i] = o + nullTrackingBytes;
                }
            } else {
                for (int i = 0; i < rows; i++) {
                    final int o = rowKeys[i].offset;
                    for (int b = 0; b < nullTrackingBytes; b++) {
                        keyBuf[o + b] = 0;
                    }
                    cursors[i] = o + nullTrackingBytes;
                }
            }
            for (int g = 0; g < specs.size(); g++) {
                final Vector vector = vectors[g];
                final long bit = 1L << g;
                if (vector == null) {
                    final Block block = nullableBlocks[g];
                    switch (specs.get(g).elementType()) {
                        case LONG -> {
                            final LongBlock lb = (LongBlock) block;
                            for (int i = 0; i < rows; i++) {
                                if ((rowNulls[i] & bit) != 0) {
                                    continue;
                                }
                                LONG_HANDLE.set(keyBuf, cursors[i], lb.getLong(lb.getFirstValueIndex(runHeadPos[i])));
                                cursors[i] += Long.BYTES;
                            }
                        }
                        case INT -> {
                            final IntBlock ib = (IntBlock) block;
                            for (int i = 0; i < rows; i++) {
                                if ((rowNulls[i] & bit) != 0) {
                                    continue;
                                }
                                INT_HANDLE.set(keyBuf, cursors[i], ib.getInt(ib.getFirstValueIndex(runHeadPos[i])));
                                cursors[i] += Integer.BYTES;
                            }
                        }
                        case DOUBLE -> {
                            final DoubleBlock db = (DoubleBlock) block;
                            for (int i = 0; i < rows; i++) {
                                if ((rowNulls[i] & bit) != 0) {
                                    continue;
                                }
                                DOUBLE_HANDLE.set(keyBuf, cursors[i], db.getDouble(db.getFirstValueIndex(runHeadPos[i])));
                                cursors[i] += Double.BYTES;
                            }
                        }
                        case BOOLEAN -> {
                            final BooleanBlock bb = (BooleanBlock) block;
                            for (int i = 0; i < rows; i++) {
                                if ((rowNulls[i] & bit) != 0) {
                                    continue;
                                }
                                keyBuf[cursors[i]] = bb.getBoolean(bb.getFirstValueIndex(runHeadPos[i])) ? (byte) 1 : (byte) 0;
                                cursors[i] += Byte.BYTES;
                            }
                        }
                        case BYTES_REF -> {
                            final BytesRef[] cacheRow = bytesRefCache[gToBytesRefIdx[g]];
                            for (int i = 0; i < rows; i++) {
                                if ((rowNulls[i] & bit) != 0) {
                                    continue;
                                }
                                final BytesRef br = cacheRow[i];
                                final int c = cursors[i];
                                INT_HANDLE.set(keyBuf, c, br.length);
                                System.arraycopy(br.bytes, br.offset, keyBuf, c + Integer.BYTES, br.length);
                                cursors[i] = c + Integer.BYTES + br.length;
                            }
                        }
                        case null -> throw new NullPointerException("element type must not be null");
                        case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                            DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                    }
                    continue;
                }
                switch (specs.get(g).elementType()) {
                    case LONG -> {
                        final LongVector lv = (LongVector) vector;
                        for (int i = 0; i < rows; i++) {
                            LONG_HANDLE.set(keyBuf, cursors[i], lv.getLong(runHeadPos[i]));
                            cursors[i] += Long.BYTES;
                        }
                    }
                    case INT -> {
                        final IntVector iv = (IntVector) vector;
                        for (int i = 0; i < rows; i++) {
                            INT_HANDLE.set(keyBuf, cursors[i], iv.getInt(runHeadPos[i]));
                            cursors[i] += Integer.BYTES;
                        }
                    }
                    case DOUBLE -> {
                        final DoubleVector dv = (DoubleVector) vector;
                        for (int i = 0; i < rows; i++) {
                            DOUBLE_HANDLE.set(keyBuf, cursors[i], dv.getDouble(runHeadPos[i]));
                            cursors[i] += Double.BYTES;
                        }
                    }
                    case BOOLEAN -> {
                        final BooleanVector bv = (BooleanVector) vector;
                        for (int i = 0; i < rows; i++) {
                            keyBuf[cursors[i]] = bv.getBoolean(runHeadPos[i]) ? (byte) 1 : (byte) 0;
                            cursors[i] += Byte.BYTES;
                        }
                    }
                    case BYTES_REF -> {
                        final BytesRef[] cacheRow = bytesRefCache[gToBytesRefIdx[g]];
                        for (int i = 0; i < rows; i++) {
                            final BytesRef br = cacheRow[i];
                            final int c = cursors[i];
                            INT_HANDLE.set(keyBuf, c, br.length);
                            System.arraycopy(br.bytes, br.offset, keyBuf, c + Integer.BYTES, br.length);
                            cursors[i] = c + Integer.BYTES + br.length;
                        }
                    }
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                        DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                }
            }
        }

        /**
         * Size each row and write its starting byte offset and length into {@link #rowKeys},
         * ready for {@link #serializeColumns} and hashing. Honors the {@link #CHUNK_SOFT_CAP}
         * soft cap and always returns at least 1 row; an oversized single row gets a chunk of
         * its own and forces {@link #keyBuf} to grow when serialized.
         *
         * <p>Per-page page→block→vector lookups are hoisted out of the row loop into
         * {@link #vectors}; the sizing loop iterates only the {@code BYTES_REF} columns
         * (fixed-width contributions are folded into {@link #fixedRowBase}). Each
         * {@code BYTES_REF} value is read once here and stashed into {@link #bytesRefCache}
         * so {@link #serializeColumns} can reuse it without a second {@code getBytesRef} call.
         */
        private int collectRowSizes(int positionOffset, int requested) {
            if (anyNullable) {
                return collectRowSizesWithNulls(positionOffset, requested);
            }
            final int brCount = brVectors.length;
            int offset = 0;
            int rows = 0;
            for (int i = 0; i < requested; i++) {
                int sz = fixedRowBase;
                for (int b = 0; b < brCount; b++) {
                    final BytesRef br = brVectors[b].getBytesRef(positionOffset + i, bytesRefCache[b][i]);
                    bytesRefCache[b][i] = br;
                    sz += br.length;
                }
                if (rows > 0 && offset + sz > CHUNK_SOFT_CAP) {
                    break;
                }
                rowKeys[i].offset = offset;
                rowKeys[i].length = sz;
                offset += sz;
                rows++;
            }
            return rows;
        }

        /**
         * {@link #collectRowSizes} for a page some key column arrived without a vector for, which also records
         * the columns each row holds no value in. A column holding none is left out of the row's size, since a
         * null takes no bytes beyond its bit in the prefix.
         */
        private int collectRowSizesWithNulls(int positionOffset, int requested) {
            final int brCount = brVectors.length;
            int offset = 0;
            int rows = 0;
            for (int i = 0; i < requested; i++) {
                final int position = positionOffset + i;
                int sz = fixedRowBase;
                long nulls = 0;
                for (int g = 0; g < nullableBlocks.length; g++) {
                    final Block block = nullableBlocks[g];
                    if (block != null && block.isNull(position)) {
                        nulls |= 1L << g;
                        sz -= fixedContribution[g];
                    }
                }
                rowNulls[i] = nulls;
                for (int b = 0; b < brCount; b++) {
                    final int g = bytesRefSpecIdx[b];
                    if ((nulls & (1L << g)) != 0) {
                        continue;
                    }
                    final BytesRefBlock brBlock = (BytesRefBlock) nullableBlocks[g];
                    final BytesRef br = brBlock == null
                        ? brVectors[b].getBytesRef(position, bytesRefCache[b][i])
                        : brBlock.getBytesRef(brBlock.getFirstValueIndex(position), bytesRefCache[b][i]);
                    bytesRefCache[b][i] = br;
                    sz += br.length;
                }
                if (rows > 0 && offset + sz > CHUNK_SOFT_CAP) {
                    break;
                }
                rowKeys[i].offset = offset;
                rowKeys[i].length = sz;
                offset += sz;
                rows++;
            }
            return rows;
        }

        private void ensureBytesRefCache() {
            if (bytesRefCache != null) {
                return;
            }
            final int brCount = brVectors.length;
            // brCount inner-array refs + brCount * BATCH_SIZE refs + brCount * BATCH_SIZE BytesRef objects
            final long bytes = (long) brCount * (RamUsageEstimator.NUM_BYTES_OBJECT_REF + (long) BATCH_SIZE
                * (RamUsageEstimator.NUM_BYTES_OBJECT_REF + BYTES_REF_SHALLOW_BYTES));
            blockFactory.adjustBreaker(bytes);
            usedBytes += bytes;
            final BytesRef[][] cache = new BytesRef[brCount][BATCH_SIZE];
            for (int b = 0; b < brCount; b++) {
                for (int i = 0; i < BATCH_SIZE; i++) {
                    cache[b][i] = new BytesRef();
                }
            }
            bytesRefCache = cache;
        }

        private void ensureKeyBuf(int size) {
            if (keyBuf.length >= size) {
                return;
            }
            final int newCap = ArrayUtil.oversize(size, Byte.BYTES);
            final long delta = (long) newCap - keyBuf.length;
            blockFactory.adjustBreaker(delta);
            keyBuf = new byte[newCap];
            usedBytes += delta;
        }

        /**
         * One key column of the chunk that arrived without a vector. A row holding no value there adds no bytes,
         * its bit in the null prefix having been written already.
         */
        private void serializeNullableColumn(int g, int positionOffset, int rows, int[] cursors) {
            final Block block = nullableBlocks[g];
            final long bit = 1L << g;
            switch (specs.get(g).elementType()) {
                case LONG -> {
                    final LongBlock lb = (LongBlock) block;
                    for (int i = 0; i < rows; i++) {
                        if ((rowNulls[i] & bit) != 0) {
                            continue;
                        }
                        LONG_HANDLE.set(keyBuf, cursors[i], lb.getLong(lb.getFirstValueIndex(positionOffset + i)));
                        cursors[i] += Long.BYTES;
                    }
                }
                case INT -> {
                    final IntBlock ib = (IntBlock) block;
                    for (int i = 0; i < rows; i++) {
                        if ((rowNulls[i] & bit) != 0) {
                            continue;
                        }
                        INT_HANDLE.set(keyBuf, cursors[i], ib.getInt(ib.getFirstValueIndex(positionOffset + i)));
                        cursors[i] += Integer.BYTES;
                    }
                }
                case DOUBLE -> {
                    final DoubleBlock db = (DoubleBlock) block;
                    for (int i = 0; i < rows; i++) {
                        if ((rowNulls[i] & bit) != 0) {
                            continue;
                        }
                        DOUBLE_HANDLE.set(keyBuf, cursors[i], db.getDouble(db.getFirstValueIndex(positionOffset + i)));
                        cursors[i] += Double.BYTES;
                    }
                }
                case BOOLEAN -> {
                    final BooleanBlock bb = (BooleanBlock) block;
                    for (int i = 0; i < rows; i++) {
                        if ((rowNulls[i] & bit) != 0) {
                            continue;
                        }
                        keyBuf[cursors[i]] = bb.getBoolean(bb.getFirstValueIndex(positionOffset + i)) ? (byte) 1 : (byte) 0;
                        cursors[i] += Byte.BYTES;
                    }
                }
                case BYTES_REF -> {
                    final BytesRef[] cacheRow = bytesRefCache[gToBytesRefIdx[g]];
                    for (int i = 0; i < rows; i++) {
                        if ((rowNulls[i] & bit) != 0) {
                            continue;
                        }
                        final BytesRef br = cacheRow[i];
                        final int c = cursors[i];
                        INT_HANDLE.set(keyBuf, c, br.length);
                        System.arraycopy(br.bytes, br.offset, keyBuf, c + Integer.BYTES, br.length);
                        cursors[i] = c + Integer.BYTES + br.length;
                    }
                }
                // case null makes this an exhaustive switch. Without it, a new element type still compiles and skips this path.
                case null -> throw new NullPointerException("element type must not be null");
                case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                    DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
            }
        }

        private void serializeColumns(int positionOffset, int rows, int[] cursors) {
            // The prefix says which columns a row holds no value in; the bytes of the rest are overwritten below.
            if (anyNullable) {
                for (int i = 0; i < rows; i++) {
                    final int o = rowKeys[i].offset;
                    for (int b = 0; b < nullTrackingBytes; b++) {
                        keyBuf[o + b] = b < Long.BYTES ? (byte) (rowNulls[i] >>> (b * Byte.SIZE)) : 0;
                    }
                    cursors[i] = o + nullTrackingBytes;
                }
            } else {
                for (int i = 0; i < rows; i++) {
                    final int o = rowKeys[i].offset;
                    for (int b = 0; b < nullTrackingBytes; b++) {
                        keyBuf[o + b] = 0;
                    }
                    cursors[i] = o + nullTrackingBytes;
                }
            }
            for (int g = 0; g < specs.size(); g++) {
                final Vector vector = vectors[g];
                if (vector == null) {
                    serializeNullableColumn(g, positionOffset, rows, cursors);
                    continue;
                }
                switch (specs.get(g).elementType()) {
                    case LONG -> {
                        LongVector lv = (LongVector) vector;
                        for (int i = 0; i < rows; i++) {
                            LONG_HANDLE.set(keyBuf, cursors[i], lv.getLong(positionOffset + i));
                            cursors[i] += Long.BYTES;
                        }
                    }
                    case INT -> {
                        IntVector iv = (IntVector) vector;
                        for (int i = 0; i < rows; i++) {
                            INT_HANDLE.set(keyBuf, cursors[i], iv.getInt(positionOffset + i));
                            cursors[i] += Integer.BYTES;
                        }
                    }
                    case DOUBLE -> {
                        DoubleVector dv = (DoubleVector) vector;
                        for (int i = 0; i < rows; i++) {
                            DOUBLE_HANDLE.set(keyBuf, cursors[i], dv.getDouble(positionOffset + i));
                            cursors[i] += Double.BYTES;
                        }
                    }
                    case BOOLEAN -> {
                        BooleanVector bv = (BooleanVector) vector;
                        for (int i = 0; i < rows; i++) {
                            keyBuf[cursors[i]] = bv.getBoolean(positionOffset + i) ? (byte) 1 : (byte) 0;
                            cursors[i] += Byte.BYTES;
                        }
                    }
                    case BYTES_REF -> {
                        final BytesRef[] cacheRow = bytesRefCache[gToBytesRefIdx[g]];
                        for (int i = 0; i < rows; i++) {
                            final BytesRef br = cacheRow[i];
                            final int c = cursors[i];
                            INT_HANDLE.set(keyBuf, c, br.length);
                            System.arraycopy(br.bytes, br.offset, keyBuf, c + Integer.BYTES, br.length);
                            cursors[i] = c + Integer.BYTES + br.length;
                        }
                    }
                    // case null makes this an exhaustive switch. Without it, a new element type still compiles and skips this path.
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                        DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                }
            }
        }

        @Override
        public Block[] getNonNullKeys(IntVector selected, BytesRefHashTable hash, BlockFactory blockFactory) {
            final int positions = selected.getPositionCount();
            final Block.Builder[] builders = new Block.Builder[specs.size()];
            final BytesRef bytesRefScratch = new BytesRef();
            final BytesRef[] decodeKeys = new BytesRef[BATCH_SIZE];
            for (int i = 0; i < BATCH_SIZE; i++) {
                decodeKeys[i] = new BytesRef();
            }
            try {
                for (int g = 0; g < builders.length; g++) {
                    builders[g] = specs.get(g).elementType().newBlockBuilder(positions, blockFactory);
                }
                for (int p = 0; p < positions; p += BATCH_SIZE) {
                    final int batchSize = Math.min(BATCH_SIZE, positions - p);
                    // Use decodeKeys[r].offset as the per-row read cursor: skip the null-tracking prefix here
                    // and advance it as each column is consumed below. The .length field is intentionally not
                    // maintained — only .bytes and .offset are read.
                    for (int r = 0; r < batchSize; r++) {
                        hash.get(selected.getInt(p + r), decodeKeys[r]);
                        decodeKeys[r].offset += nullTrackingBytes;
                    }
                    for (int g = 0; g < specs.size(); g++) {
                        switch (specs.get(g).elementType()) {
                            case LONG -> {
                                var b = (LongBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    final BytesRef k = decodeKeys[r];
                                    b.appendLong((long) LONG_HANDLE.get(k.bytes, k.offset));
                                    k.offset += Long.BYTES;
                                }
                            }
                            case INT -> {
                                var b = (IntBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    final BytesRef k = decodeKeys[r];
                                    b.appendInt((int) INT_HANDLE.get(k.bytes, k.offset));
                                    k.offset += Integer.BYTES;
                                }
                            }
                            case DOUBLE -> {
                                var b = (DoubleBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    final BytesRef k = decodeKeys[r];
                                    b.appendDouble((double) DOUBLE_HANDLE.get(k.bytes, k.offset));
                                    k.offset += Double.BYTES;
                                }
                            }
                            case BOOLEAN -> {
                                var b = (BooleanBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    final BytesRef k = decodeKeys[r];
                                    b.appendBoolean(k.bytes[k.offset] != 0);
                                    k.offset += Byte.BYTES;
                                }
                            }
                            case BYTES_REF -> {
                                var b = (BytesRefBlock.Builder) builders[g];
                                for (int r = 0; r < batchSize; r++) {
                                    final BytesRef k = decodeKeys[r];
                                    final int len = (int) INT_HANDLE.get(k.bytes, k.offset);
                                    bytesRefScratch.bytes = k.bytes;
                                    bytesRefScratch.offset = k.offset + Integer.BYTES;
                                    bytesRefScratch.length = len;
                                    b.appendBytesRef(bytesRefScratch);
                                    k.offset += Integer.BYTES + len;
                                }
                            }
                            // case null makes this an exhaustive switch. Without it, a new element type still compiles and skips this path.
                            case null -> throw new NullPointerException("element type must not be null");
                            case NULL, FLOAT, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                                DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                        }
                    }
                }
                return Block.Builder.buildAll(builders);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        @Override
        public void close() {
            final long bytes = usedBytes;
            usedBytes = 0;
            blockFactory.adjustBreaker(-bytes);
            prefetchBarrier.flush();
        }
    }

    private static boolean advanceFixedEncoders(Group[] groups) {
        boolean singleEntry = true;
        for (Group g : groups) {
            var encoder = g.encoder;
            g.positionOffset++;
            while (g.positionOffset >= encoder.positionCount()) {
                encoder.encodeNextBatch();
                g.positionOffset = 0;
                g.valueOffset = 0;
            }
            g.valueCount = encoder.valueCount(g.positionOffset);
            singleEntry &= (g.valueCount == 1);
        }
        return singleEntry;
    }

    private static void clearFixedSlot(long[] key, int word, int shift, ElementType type) {
        switch (type) {
            case LONG, DOUBLE -> key[word] = 0L;
            case INT -> key[word] &= ~(0xFFFF_FFFFL << shift);
            case BOOLEAN -> key[word] &= ~(0xFFL << shift);
            // case null makes this an exhaustive switch.
            case null -> throw new NullPointerException("element type must not be null");
            case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + type);
        }
    }

    private static boolean readFixedValue(Group group, int valueIndex, BreakingBytesRefBuilder scratch, long[] key, int word, int shift) {
        clearFixedSlot(key, word, shift, group.spec.elementType());
        scratch.setLength(0);
        if (group.encoder.read(valueIndex, scratch) == 0) {
            return false;
        }
        final byte[] buf = scratch.bytes();
        switch (group.spec.elementType()) {
            case LONG, DOUBLE -> key[word] = (long) LONG_HANDLE.get(buf, 0);
            case INT -> key[word] |= Integer.toUnsignedLong((int) INT_HANDLE.get(buf, 0)) << shift;
            case BOOLEAN -> key[word] |= (buf[0] != 0 ? 1L : 0L) << shift;
            // case null makes this an exhaustive switch.
            case null -> throw new NullPointerException("element type must not be null");
            case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + group.spec.elementType());
        }
        return true;
    }

    /**
     * Reusable breaker-charged batch scratch buffers for inserting single-valued pages into {@link FixedLongsSwissHash}.
     */
    private static final class FixedLongsBatchWork implements Releasable {
        private static final int BATCH_SIZE = 128;

        private final FixedLongsSwissHash hash;
        private final int[] wordIdx;
        private final int[] bitShift;
        private final int wordCount;
        private final int emitBatchSize;
        private final BlockFactory blockFactory;
        private final List<GroupSpec> specs;
        private final boolean isFourIntFastPath;

        private final long[] batchKeys;
        private final long[] batchNulls;
        private final long[] w0s;
        private final long[] w1s;
        private final int[] chunkIds;
        private final int[] groupIds;
        private final Vector[] vectors;
        private final Block[] nullableBlocks;
        private final boolean runCombineEnabled;
        private final byte[] runHeadIdx;
        private long usedBytes;

        FixedLongsBatchWork(
            FixedLongsSwissHash hash,
            int[] wordIdx,
            int[] bitShift,
            int wordCount,
            int emitBatchSize,
            BlockFactory blockFactory,
            List<GroupSpec> specs,
            boolean runCombineEnabled
        ) {
            this.hash = hash;
            this.wordIdx = wordIdx;
            this.bitShift = bitShift;
            this.wordCount = wordCount;
            this.emitBatchSize = emitBatchSize;
            this.blockFactory = blockFactory;
            this.specs = specs;
            this.runCombineEnabled = runCombineEnabled;
            this.isFourIntFastPath = wordCount == 2
                && specs.size() == 4
                && specs.get(0).elementType() == ElementType.INT
                && specs.get(1).elementType() == ElementType.INT
                && specs.get(2).elementType() == ElementType.INT
                && specs.get(3).elementType() == ElementType.INT
                && wordIdx[0] == 0
                && bitShift[0] == 0
                && wordIdx[1] == 0
                && bitShift[1] == 32
                && wordIdx[2] == 1
                && bitShift[2] == 0
                && wordIdx[3] == 1
                && bitShift[3] == 32;

            final long keysBytes = (long) BATCH_SIZE * wordCount * Long.BYTES;
            final long nullBytes = (long) BATCH_SIZE * Long.BYTES;
            final long wordPairBytes = wordCount == 2 ? (long) BATCH_SIZE * 2L * Long.BYTES : 0L;
            final long idBytes = (long) (BATCH_SIZE + emitBatchSize) * Integer.BYTES;
            final long refBytes = (long) specs.size() * 2L * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            final long runCombineBytes = runCombineEnabled ? BATCH_SIZE : 0L;
            final long totalBytes = keysBytes + nullBytes + wordPairBytes + idBytes + refBytes + runCombineBytes;
            blockFactory.adjustBreaker(totalBytes);
            this.usedBytes = totalBytes;
            boolean success = false;
            try {
                this.batchKeys = new long[BATCH_SIZE * wordCount];
                this.batchNulls = new long[BATCH_SIZE];
                this.w0s = wordCount == 2 ? new long[BATCH_SIZE] : null;
                this.w1s = wordCount == 2 ? new long[BATCH_SIZE] : null;
                this.chunkIds = new int[BATCH_SIZE];
                this.groupIds = new int[emitBatchSize];
                this.vectors = new Vector[specs.size()];
                this.nullableBlocks = new Block[specs.size()];
                this.runHeadIdx = runCombineEnabled ? new byte[BATCH_SIZE] : null;
                success = true;
            } finally {
                if (success == false) {
                    usedBytes = 0;
                    blockFactory.adjustBreaker(-totalBytes);
                }
            }
        }

        void bulkAdd(Page page, GroupingAggregatorFunction.AddInput addInput, boolean anyNullable) {
            final int positionCount = page.getPositionCount();
            for (int g = 0; g < specs.size(); g++) {
                final Block block = page.getBlock(specs.get(g).channel());
                vectors[g] = block.asVector();
                nullableBlocks[g] = anyNullable && vectors[g] == null ? block : null;
            }
            try {
                int positionOffset = 0;
                while (positionOffset < positionCount) {
                    final int emitSize = Math.min(emitBatchSize, positionCount - positionOffset);
                    int batchOffset = 0;
                    while (batchOffset < emitSize) {
                        final int chunkSize = Math.min(BATCH_SIZE, emitSize - batchOffset);
                        final int absPos = positionOffset + batchOffset;
                        if (anyNullable == false && wordCount == 2) {
                            fillWordPair(absPos, chunkSize);
                            if (runCombineEnabled && chunkSize > 1) {
                                final int unique = compactWordPairRuns(chunkSize);
                                hash.bulkAdd2(w0s, w1s, chunkIds, unique);
                                if (unique == chunkSize) {
                                    System.arraycopy(chunkIds, 0, groupIds, batchOffset, chunkSize);
                                } else {
                                    for (int i = 0; i < chunkSize; i++) {
                                        groupIds[batchOffset + i] = chunkIds[runHeadIdx[i]];
                                    }
                                }
                            } else {
                                hash.bulkAdd2(w0s, w1s, chunkIds, chunkSize);
                                System.arraycopy(chunkIds, 0, groupIds, batchOffset, chunkSize);
                            }
                        } else {
                            final boolean anyNull = fillGeneral(absPos, chunkSize, anyNullable);
                            if (runCombineEnabled && chunkSize > 1) {
                                final int unique = compactGeneralRuns(chunkSize, anyNull);
                                hash.bulkAdd(batchKeys, anyNull ? batchNulls : null, chunkIds, unique);
                                if (unique == chunkSize) {
                                    System.arraycopy(chunkIds, 0, groupIds, batchOffset, chunkSize);
                                } else {
                                    for (int i = 0; i < chunkSize; i++) {
                                        groupIds[batchOffset + i] = chunkIds[runHeadIdx[i]];
                                    }
                                }
                            } else {
                                hash.bulkAdd(batchKeys, anyNull ? batchNulls : null, chunkIds, chunkSize);
                                System.arraycopy(chunkIds, 0, groupIds, batchOffset, chunkSize);
                            }
                        }
                        batchOffset += chunkSize;
                    }
                    emitBatch(blockFactory, addInput, groupIds, positionOffset, emitSize);
                    positionOffset += emitSize;
                }
            } finally {
                Arrays.fill(vectors, null);
                Arrays.fill(nullableBlocks, null);
            }
        }

        private int compactWordPairRuns(int chunkSize) {
            long prev0 = w0s[0];
            long prev1 = w1s[0];
            runHeadIdx[0] = 0;
            int u = 1;
            for (int i = 1; i < chunkSize; i++) {
                final long c0 = w0s[i];
                final long c1 = w1s[i];
                if (c0 != prev0 || c1 != prev1) {
                    w0s[u] = c0;
                    w1s[u] = c1;
                    prev0 = c0;
                    prev1 = c1;
                    u++;
                }
                runHeadIdx[i] = (byte) (u - 1);
            }
            return u;
        }

        private int compactGeneralRuns(int chunkSize, boolean anyNull) {
            long prevNull = anyNull ? batchNulls[0] : 0L;
            runHeadIdx[0] = 0;
            int u = 1;
            for (int i = 1; i < chunkSize; i++) {
                final long curNull = anyNull ? batchNulls[i] : 0L;
                final int curOff = i * wordCount;
                final int prevOff = (u - 1) * wordCount;
                boolean same = curNull == prevNull;
                if (same) {
                    for (int w = 0; w < wordCount; w++) {
                        if (batchKeys[curOff + w] != batchKeys[prevOff + w]) {
                            same = false;
                            break;
                        }
                    }
                }
                if (same == false) {
                    final int dstOff = u * wordCount;
                    if (dstOff != curOff) {
                        System.arraycopy(batchKeys, curOff, batchKeys, dstOff, wordCount);
                    }
                    if (anyNull) {
                        batchNulls[u] = curNull;
                        prevNull = curNull;
                    }
                    u++;
                }
                runHeadIdx[i] = (byte) (u - 1);
            }
            return u;
        }

        private void fillWordPair(int absPos, int chunkSize) {
            if (isFourIntFastPath) {
                final IntVector v0 = (IntVector) vectors[0];
                final IntVector v1 = (IntVector) vectors[1];
                final IntVector v2 = (IntVector) vectors[2];
                final IntVector v3 = (IntVector) vectors[3];
                for (int i = 0; i < chunkSize; i++) {
                    final int p = absPos + i;
                    w0s[i] = Integer.toUnsignedLong(v0.getInt(p)) | (Integer.toUnsignedLong(v1.getInt(p)) << 32);
                    w1s[i] = Integer.toUnsignedLong(v2.getInt(p)) | (Integer.toUnsignedLong(v3.getInt(p)) << 32);
                }
                return;
            }
            Arrays.fill(w0s, 0, chunkSize, 0L);
            Arrays.fill(w1s, 0, chunkSize, 0L);
            for (int g = 0; g < specs.size(); g++) {
                final long[] dst = wordIdx[g] == 0 ? w0s : w1s;
                final int shift = bitShift[g];
                final Vector vector = vectors[g];
                switch (specs.get(g).elementType()) {
                    case LONG -> {
                        final LongVector lv = (LongVector) vector;
                        for (int i = 0; i < chunkSize; i++) {
                            dst[i] = lv.getLong(absPos + i);
                        }
                    }
                    case DOUBLE -> {
                        final DoubleVector dv = (DoubleVector) vector;
                        for (int i = 0; i < chunkSize; i++) {
                            dst[i] = Double.doubleToRawLongBits(dv.getDouble(absPos + i));
                        }
                    }
                    case INT -> {
                        final IntVector iv = (IntVector) vector;
                        for (int i = 0; i < chunkSize; i++) {
                            dst[i] |= Integer.toUnsignedLong(iv.getInt(absPos + i)) << shift;
                        }
                    }
                    case BOOLEAN -> {
                        final BooleanVector bv = (BooleanVector) vector;
                        for (int i = 0; i < chunkSize; i++) {
                            dst[i] |= (bv.getBoolean(absPos + i) ? 1L : 0L) << shift;
                        }
                    }
                    // case null makes this an exhaustive switch.
                    case null -> throw new NullPointerException("element type must not be null");
                    case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                        LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                }
            }
        }

        private boolean fillGeneral(int absPos, int chunkSize, boolean anyNullable) {
            Arrays.fill(batchKeys, 0, chunkSize * wordCount, 0L);
            if (anyNullable) {
                Arrays.fill(batchNulls, 0, chunkSize, 0L);
            }
            boolean anyNull = false;
            for (int g = 0; g < specs.size(); g++) {
                final int w = wordIdx[g];
                final int shift = bitShift[g];
                final long nullBit = 1L << g;
                final Vector vector = vectors[g];
                if (vector != null) {
                    switch (specs.get(g).elementType()) {
                        case LONG -> {
                            final LongVector lv = (LongVector) vector;
                            for (int i = 0; i < chunkSize; i++) {
                                batchKeys[i * wordCount + w] = lv.getLong(absPos + i);
                            }
                        }
                        case DOUBLE -> {
                            final DoubleVector dv = (DoubleVector) vector;
                            for (int i = 0; i < chunkSize; i++) {
                                batchKeys[i * wordCount + w] = Double.doubleToRawLongBits(dv.getDouble(absPos + i));
                            }
                        }
                        case INT -> {
                            final IntVector iv = (IntVector) vector;
                            for (int i = 0; i < chunkSize; i++) {
                                batchKeys[i * wordCount + w] |= Integer.toUnsignedLong(iv.getInt(absPos + i)) << shift;
                            }
                        }
                        case BOOLEAN -> {
                            final BooleanVector bv = (BooleanVector) vector;
                            for (int i = 0; i < chunkSize; i++) {
                                batchKeys[i * wordCount + w] |= (bv.getBoolean(absPos + i) ? 1L : 0L) << shift;
                            }
                        }
                        // case null makes this an exhaustive switch.
                        case null -> throw new NullPointerException("element type must not be null");
                        case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                            LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                    }
                } else {
                    final Block block = nullableBlocks[g];
                    switch (specs.get(g).elementType()) {
                        case LONG -> {
                            final LongBlock lb = (LongBlock) block;
                            for (int i = 0; i < chunkSize; i++) {
                                final int p = absPos + i;
                                if (lb.isNull(p)) {
                                    batchNulls[i] |= nullBit;
                                    anyNull = true;
                                } else {
                                    batchKeys[i * wordCount + w] = lb.getLong(lb.getFirstValueIndex(p));
                                }
                            }
                        }
                        case DOUBLE -> {
                            final DoubleBlock db = (DoubleBlock) block;
                            for (int i = 0; i < chunkSize; i++) {
                                final int p = absPos + i;
                                if (db.isNull(p)) {
                                    batchNulls[i] |= nullBit;
                                    anyNull = true;
                                } else {
                                    batchKeys[i * wordCount + w] = Double.doubleToRawLongBits(db.getDouble(db.getFirstValueIndex(p)));
                                }
                            }
                        }
                        case INT -> {
                            final IntBlock ib = (IntBlock) block;
                            for (int i = 0; i < chunkSize; i++) {
                                final int p = absPos + i;
                                if (ib.isNull(p)) {
                                    batchNulls[i] |= nullBit;
                                    anyNull = true;
                                } else {
                                    batchKeys[i * wordCount + w] |= Integer.toUnsignedLong(ib.getInt(ib.getFirstValueIndex(p))) << shift;
                                }
                            }
                        }
                        case BOOLEAN -> {
                            final BooleanBlock bb = (BooleanBlock) block;
                            for (int i = 0; i < chunkSize; i++) {
                                final int p = absPos + i;
                                if (bb.isNull(p)) {
                                    batchNulls[i] |= nullBit;
                                    anyNull = true;
                                } else {
                                    batchKeys[i * wordCount + w] |= (bb.getBoolean(bb.getFirstValueIndex(p)) ? 1L : 0L) << shift;
                                }
                            }
                        }
                        // case null makes this an exhaustive switch.
                        case null -> throw new NullPointerException("element type must not be null");
                        case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                            LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException("unsupported type: " + specs.get(g).elementType());
                    }
                }
            }
            return anyNull;
        }

        Block[] getKeys(IntVector selected, boolean checkNulls) {
            final int positions = selected.getPositionCount();
            final Block.Builder[] builders = new Block.Builder[specs.size()];
            final long[] keyScratch = new long[wordCount];
            try {
                for (int g = 0; g < builders.length; g++) {
                    builders[g] = specs.get(g).elementType().newBlockBuilder(positions, blockFactory);
                }
                for (int i = 0; i < positions; i++) {
                    final int id = selected.getInt(i);
                    hash.getKey(id, keyScratch, 0);
                    final long nullMask = checkNulls ? hash.getNullMask(id) : 0L;
                    for (int g = 0; g < specs.size(); g++) {
                        if (checkNulls && (nullMask & (1L << g)) != 0L) {
                            builders[g].appendNull();
                            continue;
                        }
                        final long word = keyScratch[wordIdx[g]];
                        final int shift = bitShift[g];
                        switch (specs.get(g).elementType()) {
                            case LONG -> ((LongBlock.Builder) builders[g]).appendLong(word);
                            case DOUBLE -> ((DoubleBlock.Builder) builders[g]).appendDouble(Double.longBitsToDouble(word));
                            case INT -> ((IntBlock.Builder) builders[g]).appendInt((int) (word >>> shift));
                            case BOOLEAN -> ((BooleanBlock.Builder) builders[g]).appendBoolean(((word >>> shift) & 1L) != 0L);
                            // case null makes this an exhaustive switch.
                            case null -> throw new NullPointerException("element type must not be null");
                            case NULL, FLOAT, BYTES_REF, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST,
                                LONG_RANGE, DOUBLE_RANGE -> throw new IllegalStateException(
                                    "unsupported type: " + specs.get(g).elementType()
                                );
                        }
                    }
                }
                return Block.Builder.buildAll(builders);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        @Override
        public void close() {
            final long bytes = usedBytes;
            usedBytes = 0;
            blockFactory.adjustBreaker(-bytes);
        }
    }

    /**
     * Per-page insert cursor for pages with multivalued positions (or {@code skipMultivalues}) on the {@link FixedLongsSwissHash} path.
     */
    private final class FixedLongsAddWork extends AddPage {
        private final Group[] groups;
        private final Block[] skippedMultivaluedKeys;
        private final BreakingBytesRefBuilder scratch;
        private final long[] keyScratch;
        private final int positionCount;
        private int position;

        FixedLongsAddWork(Page page, GroupingAggregatorFunction.AddInput addInput, int batchSize, Block[] skippedMultivaluedKeys) {
            super(blockFactory, emitBatchSize, addInput);
            this.skippedMultivaluedKeys = skippedMultivaluedKeys;
            this.keyScratch = new long[fixedWordCount];
            BreakingBytesRefBuilder scratch = null;
            Group[] groups = new Group[specs.size()];
            boolean success = false;
            try {
                scratch = new BreakingBytesRefBuilder(blockFactory.breaker(), "PackedValuesBlockHash.fixedAdd", Long.BYTES + 1);
                for (int g = 0; g < groups.length; g++) {
                    groups[g] = new Group(specs.get(g), page, batchSize, skippedMultivaluedKeys.length > 0);
                }
                success = true;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(super::close, Releasables.wrap(groups), scratch);
                }
            }
            this.scratch = scratch;
            this.groups = groups;
            this.positionCount = page.getPositionCount();
        }

        void add() {
            for (position = 0; position < positionCount; position++) {
                final boolean singleEntry = advanceFixedEncoders(groups);
                if (anyMultivalued(skippedMultivaluedKeys, position)) {
                    appendNullSv(position);
                    skipValues(groups);
                } else if (singleEntry) {
                    Arrays.fill(keyScratch, 0L);
                    long nullMask = 0L;
                    for (int g = 0; g < groups.length; g++) {
                        final Group group = groups[g];
                        if (readFixedValue(group, group.valueOffset++, scratch, keyScratch, fixedWordIdx[g], fixedBitShift[g]) == false) {
                            nullMask |= 1L << g;
                            seenNull = true;
                        }
                    }
                    appendOrdSv(position, Math.toIntExact(hashOrdToGroup(fixedLongsHash.add(keyScratch, 0, nullMask))));
                } else {
                    Arrays.fill(keyScratch, 0L);
                    long nullMask = 0L;
                    int g = 0;
                    do {
                        for (int k = g; k < groups.length; k++) {
                            final Group group = groups[k];
                            final long bit = 1L << k;
                            nullMask &= ~bit;
                            if (readFixedValue(
                                group,
                                group.valueOffset + group.writtenValues,
                                scratch,
                                keyScratch,
                                fixedWordIdx[k],
                                fixedBitShift[k]
                            ) == false) {
                                assert group.valueCount == 1 : "null value in non-singleton list";
                                nullMask |= bit;
                                seenNull = true;
                            }
                            group.writtenValues++;
                        }
                        appendOrdInMv(position, Math.toIntExact(hashOrdToGroup(fixedLongsHash.add(keyScratch, 0, nullMask))));
                        g = rewindFixedKeys();
                    } while (g >= 0);
                    finishMv();
                    for (Group group : groups) {
                        group.valueOffset += group.valueCount;
                    }
                }
            }
            flushRemaining();
        }

        private int rewindFixedKeys() {
            int g = groups.length - 1;
            Group group = groups[g];
            clearFixedSlot(keyScratch, fixedWordIdx[g], fixedBitShift[g], group.spec.elementType());
            while (group.writtenValues == group.valueCount) {
                group.writtenValues = 0;
                if (g == 0) {
                    return -1;
                }
                group = groups[--g];
                clearFixedSlot(keyScratch, fixedWordIdx[g], fixedBitShift[g], group.spec.elementType());
            }
            return g;
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(super::close, Releasables.wrap(groups), scratch);
        }
    }

    /**
     * Per-page lookup iterator on the {@link FixedLongsSwissHash} path, including multivalued keys and optional miss handling.
     */
    private final class FixedLongsLookupWork implements ReleasableIterator<IntBlock> {
        private final Group[] groups;
        private final BlockFactory resultFactory;
        private final long targetByteSize;
        private final int positionCount;
        private final BreakingBytesRefBuilder scratch;
        private final Block[] multivaluedKeys;
        private final long[] keyScratch;
        private int position;

        FixedLongsLookupWork(
            Page page,
            BlockFactory resultFactory,
            long targetByteSize,
            int batchSize,
            BreakingBytesRefBuilder scratch,
            boolean multivaluesMiss
        ) {
            this.multivaluedKeys = multivaluesMiss ? multivaluedKeys(page) : new Block[0];
            boolean direct = multivaluedKeys.length > 0;
            Group[] groups = new Group[specs.size()];
            boolean success = false;
            try {
                for (int g = 0; g < groups.length; g++) {
                    groups[g] = new Group(specs.get(g), page, batchSize, direct);
                }
                success = true;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(groups);
                }
            }
            this.groups = groups;
            this.resultFactory = resultFactory;
            this.targetByteSize = targetByteSize;
            this.positionCount = page.getPositionCount();
            this.scratch = scratch;
            this.keyScratch = new long[fixedWordCount];
            for (Block key : multivaluedKeys) {
                key.incRef();
            }
        }

        @Override
        public boolean hasNext() {
            return position < positionCount;
        }

        @Override
        public IntBlock next() {
            int size = Math.toIntExact(Math.min(positionCount - position, targetByteSize / Integer.BYTES / 2));
            try (IntBlock.Builder ords = resultFactory.newIntBlockBuilder(size)) {
                if (ords.estimatedBytes() > targetByteSize) {
                    throw new IllegalStateException(
                        "initial builder overshot target [" + ords.estimatedBytes() + "] vs [" + targetByteSize + "]"
                    );
                }
                while (position < positionCount && ords.estimatedBytes() < targetByteSize) {
                    final boolean singleEntry = advanceFixedEncoders(groups);
                    if (anyMultivalued(multivaluedKeys, position)) {
                        ords.appendNull();
                        skipValues(groups);
                    } else if (singleEntry) {
                        Arrays.fill(keyScratch, 0L);
                        long nullMask = 0L;
                        for (int g = 0; g < groups.length; g++) {
                            final Group group = groups[g];
                            if (readFixedValue(
                                group,
                                group.valueOffset++,
                                scratch,
                                keyScratch,
                                fixedWordIdx[g],
                                fixedBitShift[g]
                            ) == false) {
                                nullMask |= 1L << g;
                            }
                        }
                        final int found = fixedLongsHash.find(keyScratch, 0, nullMask);
                        if (found < 0) {
                            ords.appendNull();
                        } else {
                            ords.appendInt(found);
                        }
                    } else {
                        Arrays.fill(keyScratch, 0L);
                        long nullMask = 0L;
                        int firstFound = -1;
                        boolean began = false;
                        int g = 0;
                        int count = 0;
                        do {
                            for (int k = g; k < groups.length; k++) {
                                final Group group = groups[k];
                                final long bit = 1L << k;
                                nullMask &= ~bit;
                                if (readFixedValue(
                                    group,
                                    group.valueOffset + group.writtenValues,
                                    scratch,
                                    keyScratch,
                                    fixedWordIdx[k],
                                    fixedBitShift[k]
                                ) == false) {
                                    assert group.valueCount == 1 : "null value in non-singleton list";
                                    nullMask |= bit;
                                }
                                group.writtenValues++;
                            }
                            final int found = fixedLongsHash.find(keyScratch, 0, nullMask);
                            if (found >= 0) {
                                if (firstFound < 0) {
                                    firstFound = found;
                                } else {
                                    if (began == false) {
                                        began = true;
                                        ords.beginPositionEntry();
                                        ords.appendInt(firstFound);
                                        count++;
                                    }
                                    ords.appendInt(found);
                                    count++;
                                    if (count > Block.MAX_LOOKUP) {
                                        throw new IllegalArgumentException("Found a single entry with " + count + " entries");
                                    }
                                }
                            }
                            g = rewindFixedKeys();
                        } while (g >= 0);
                        if (firstFound < 0) {
                            ords.appendNull();
                        } else if (began) {
                            ords.endPositionEntry();
                        } else {
                            ords.appendInt(firstFound);
                        }
                        for (Group group : groups) {
                            group.valueOffset += group.valueCount;
                        }
                    }
                    position++;
                }
                return ords.build();
            }
        }

        private int rewindFixedKeys() {
            int g = groups.length - 1;
            Group group = groups[g];
            clearFixedSlot(keyScratch, fixedWordIdx[g], fixedBitShift[g], group.spec.elementType());
            while (group.writtenValues == group.valueCount) {
                group.writtenValues = 0;
                if (g == 0) {
                    return -1;
                }
                group = groups[--g];
                clearFixedSlot(keyScratch, fixedWordIdx[g], fixedBitShift[g], group.spec.elementType());
            }
            return g;
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(Releasables.wrap(groups), scratch, Releasables.wrap(multivaluedKeys));
        }
    }
}
