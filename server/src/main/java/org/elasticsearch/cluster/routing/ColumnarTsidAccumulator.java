/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Nullable;

import java.util.Arrays;

/**
 * Accumulates one tsid per document row while dimension values are visited <b>column by column</b>,
 * without buffering the values themselves.
 *
 * <p>That works because murmur3-128's streaming state is just {@code (h1, h2)} plus a tail, and each
 * dimension contributes a whole number of 16-byte blocks to the two streams a tsid needs. The full
 * hash takes 4 words per dimension — 32 bytes, exactly two blocks — so it is always block aligned.
 * Name similarity takes 1 word, half a block, so one pending word per row is held until the next
 * dimension completes the block.
 *
 * <p>Callers must present each row's dimensions in {@code (path, insertion order)} order, which a
 * column-major scan gets for free by visiting columns sorted by path.
 *
 * <p>Obtain an instance with {@link #create}; the tsid layouts differ only in their prefix bytes.
 */
abstract class ColumnarTsidAccumulator {

    private static final int FULL_HASH_BYTES_PER_DIMENSION = 4 * Long.BYTES;
    private static final int NAME_HASH_BYTES_PER_DIMENSION = Long.BYTES;

    private final int slotCount;

    /**
     * When non-null, maps {@code batch row index → accumulator slot}; rows with value {@code -1} are
     * outside the subset and will be silently skipped in {@link #add}. When null, slot == row.
     */
    @Nullable
    private final int[] rowToSlot;

    /** Full-hash accumulator, {@link MurmurHash3#STATE_SIZE} words per slot. */
    private final long[] fullState;
    /** Name-similarity accumulator, {@link MurmurHash3#STATE_SIZE} words per slot. */
    private final long[] nameState;
    /** Half-block of the name-similarity stream awaiting its partner; valid when the count is odd. */
    private final long[] namePending;
    /** Dimensions folded per slot. Drives both stream lengths and the name stream's tail parity. */
    private final int[] entryCount;

    // Distinct holders: a finished full hash stays live while the prefix bytes are derived, and
    // deriving the prefix byte overwrites `scratch`.
    private final MurmurHash3.Hash128 fullHash = new MurmurHash3.Hash128();
    private final MurmurHash3.Hash128 nameHash = new MurmurHash3.Hash128();
    final MurmurHash3.Hash128 scratch = new MurmurHash3.Hash128();

    /**
     * Creates an accumulator for all rows of a batch.
     *
     * @param docCount               total number of rows in the batch
     * @param singleBytePrefixLayout selects the tsid layout, see {@link TsidLayout#singleBytePrefix()}
     * @param prefixedDimensionsHash whether the single-prefix-byte layout carries the prefixed-dimensions hash, which is the case
     *                               when {@link TsidLayout#prefixedDimensionMatcher()} is non-null
     */
    static ColumnarTsidAccumulator create(int docCount, boolean singleBytePrefixLayout, boolean prefixedDimensionsHash) {
        return create(docCount, null, singleBytePrefixLayout, prefixedDimensionsHash);
    }

    /**
     * Creates an accumulator for a subset of rows.
     *
     * <p>When {@code rows} is non-null the scan loops visit all rows in the source batch but only
     * the rows listed in {@code rows[]} contribute to the hash; rows outside the subset are silently
     * skipped. The returned array from {@link #build()} has length {@code rows.length}, with
     * {@code result[k]} being the tsid for {@code rows[k]}.
     *
     * <p>When {@code rows} is null the behavior is identical to
     * {@link #create(int, boolean, boolean)}: every row contributes and the result has length {@code docCount}.
     *
     * @param docCount               total number of rows in the source batch (used to size the rowToSlot map)
     * @param rows                   batch row indices in the subset, or null for all rows
     * @param singleBytePrefixLayout selects the tsid layout, see {@link TsidLayout#singleBytePrefix()}
     * @param prefixedDimensionsHash whether the single-prefix-byte layout carries the prefixed-dimensions hash, which is the case
     *                               when {@link TsidLayout#prefixedDimensionMatcher()} is non-null
     */
    static ColumnarTsidAccumulator create(
        int docCount,
        @Nullable int[] rows,
        boolean singleBytePrefixLayout,
        boolean prefixedDimensionsHash
    ) {
        int slotCount = docCount;
        int[] rowToSlot = null;
        if (rows != null) {
            // Build the inverse map: rowToSlot[batchRow] = slot in result array, or -1 when not in subset.
            rowToSlot = new int[docCount];
            Arrays.fill(rowToSlot, -1);
            for (int k = 0; k < rows.length; k++) {
                rowToSlot[rows[k]] = k;
            }
            slotCount = rows.length;
        }
        if (singleBytePrefixLayout) {
            return new SingleBytePrefix(slotCount, rowToSlot, prefixedDimensionsHash);
        }
        assert prefixedDimensionsHash == false : "the multi-prefix-byte layout predates the prefixed-dimensions hash";
        return new MultiBytePrefix(slotCount, rowToSlot);
    }

    private ColumnarTsidAccumulator(int slotCount, @Nullable int[] rowToSlot) {
        this.slotCount = slotCount;
        this.rowToSlot = rowToSlot;
        // Seed is 0, so zero-filled arrays are already correctly initialised accumulator states.
        this.fullState = new long[slotCount * MurmurHash3.STATE_SIZE];
        this.nameState = new long[slotCount * MurmurHash3.STATE_SIZE];
        this.namePending = new long[slotCount];
        this.entryCount = new int[slotCount];
    }

    /**
     * Whether {@code row} contributes to the result: always true without a row-subset, otherwise true for the rows of the subset.
     * A scan that validates values as it decodes them uses this to leave the rows outside the subset alone, so that a value that
     * is rejected in one of them cannot fail the rows that remain.
     */
    final boolean includes(int row) {
        return rowToSlot == null || rowToSlot[row] >= 0;
    }

    /**
     * Folds one dimension value into {@code row}. When a row-subset was specified at creation, rows
     * outside the subset are silently ignored.
     *
     * @param pathGroup          id of the value's path, equal for consecutive values sharing one. Keyed on path
     *                           equality rather than column identity, because two leaf columns can report the
     *                           same full path (dotted and nested spellings are not merged).
     * @param prefixRank         {@link TsidBuilder#prefixByteRank} of the value's path
     * @param prefixedDimension  {@link TsidBuilder#isPrefixedDimension} of the value's path; must be false unless the
     *                           accumulator was created with the prefixed-dimensions hash
     */
    final void add(
        int row,
        long pathH1,
        long pathH2,
        long valueH1,
        long valueH2,
        int pathGroup,
        int prefixRank,
        boolean prefixedDimension
    ) {
        int slot = rowToSlot == null ? row : rowToSlot[row];
        if (slot < 0) {
            // row is outside the subset; skip it
            return;
        }
        int stateOffset = slot * MurmurHash3.STATE_SIZE;
        int count = entryCount[slot];

        MurmurHash3.mixTwoBlocks(fullState, stateOffset, pathH1, pathH2, valueH1, valueH2);

        // Name-similarity stream: buffer on even counts, complete the block on odd ones.
        long nameWord = pathH1 ^ pathH2;
        if ((count & 1) == 0) {
            namePending[slot] = nameWord;
        } else {
            MurmurHash3.mixBlock(nameState, stateOffset, namePending[slot], nameWord);
        }

        addPrefixInput(slot, pathH1, pathH2, valueH1, valueH2, pathGroup, prefixRank, prefixedDimension);

        entryCount[slot] = count + 1;
    }

    /** @throws IllegalArgumentException if any row in the set received no dimension values */
    final BytesRef[] build() {
        BytesRef[] tsids = new BytesRef[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            int count = entryCount[slot];
            TsidBuilder.throwIfNoDimensions(count);
            int stateOffset = slot * MurmurHash3.STATE_SIZE;
            MurmurHash3.finalizeAlignedHash(fullHash, count * FULL_HASH_BYTES_PER_DIMENSION, fullState, stateOffset);
            tsids[slot] = finish(slot, count, fullHash);
        }
        return tsids;
    }

    /** Records whatever this layout derives its prefix bytes from. {@code slot} is the accumulator slot, not the batch row. */
    abstract void addPrefixInput(
        int slot,
        long pathH1,
        long pathH2,
        long valueH1,
        long valueH2,
        int pathGroup,
        int prefixRank,
        boolean prefixedDimension
    );

    /** Assembles one slot's tsid from its finished full hash. */
    abstract BytesRef finish(int slot, int count, MurmurHash3.Hash128 fullHash);

    /** Completes the name-similarity stream for the given accumulator slot. The returned holder is shared until the next call. */
    final MurmurHash3.Hash128 finalizeNameHash(int slot, int count) {
        int byteLength = count * NAME_HASH_BYTES_PER_DIMENSION;
        int stateOffset = slot * MurmurHash3.STATE_SIZE;
        if ((count & 1) == 0) {
            return MurmurHash3.finalizeAlignedHash(nameHash, byteLength, nameState, stateOffset);
        }
        return MurmurHash3.finalizeHashWithLongTail(nameHash, byteLength, nameState, stateOffset, namePending[slot]);
    }

    /**
     * Takes the prefix byte from the row's lowest-ranked special dimension, or from the
     * name-similarity stream when it has none. When the layout carries the prefixed-dimensions hash,
     * the row's prefixed dimensions are folded into a third stream, shaped like the full hash: 4 words
     * per dimension, so always block aligned.
     */
    private static final class SingleBytePrefix extends ColumnarTsidAccumulator {

        /** Lowest rank seen per slot, and the value hash that produced it. */
        private final int[] bestRank;
        private final long[] bestValue;
        /** Prefixed-dimensions accumulator, {@link MurmurHash3#STATE_SIZE} words per slot; null when the layout has no such hash. */
        @Nullable
        private final long[] prefixedState;
        /** Prefixed dimensions folded per slot; null when the layout has no such hash. */
        @Nullable
        private final int[] prefixedCount;
        private final MurmurHash3.Hash128 prefixedHash = new MurmurHash3.Hash128();

        SingleBytePrefix(int slotCount, @Nullable int[] rowToSlot, boolean prefixedDimensionsHash) {
            super(slotCount, rowToSlot);
            this.bestRank = new int[slotCount];
            Arrays.fill(this.bestRank, TsidBuilder.PREFIX_RANK_NONE);
            this.bestValue = new long[slotCount * 2];
            this.prefixedState = prefixedDimensionsHash ? new long[slotCount * MurmurHash3.STATE_SIZE] : null;
            this.prefixedCount = prefixedDimensionsHash ? new int[slotCount] : null;
        }

        @Override
        void addPrefixInput(
            int slot,
            long pathH1,
            long pathH2,
            long valueH1,
            long valueH2,
            int pathGroup,
            int prefixRank,
            boolean prefixedDimension
        ) {
            // Strict `<` keeps the first occurrence, so an array-valued special field uses its first
            // value, as the row path's sorted-order lookup does.
            if (prefixRank < bestRank[slot]) {
                bestRank[slot] = prefixRank;
                bestValue[slot * 2] = valueH1;
                bestValue[slot * 2 + 1] = valueH2;
            }
            if (prefixedDimension) {
                assert prefixedState != null : "prefixed dimension folded into a layout without the prefixed-dimensions hash";
                MurmurHash3.mixTwoBlocks(prefixedState, slot * MurmurHash3.STATE_SIZE, pathH1, pathH2, valueH1, valueH2);
                prefixedCount[slot]++;
            }
        }

        @Override
        BytesRef finish(int slot, int count, MurmurHash3.Hash128 fullHash) {
            // The name stream is only needed when no special dimension claimed the prefix byte.
            MurmurHash3.Hash128 nameSimilarityHash = bestRank[slot] == TsidBuilder.PREFIX_RANK_NONE ? finalizeNameHash(slot, count) : null;
            byte prefixByte = TsidBuilder.singleBytePrefix(
                bestRank[slot],
                bestValue[slot * 2],
                bestValue[slot * 2 + 1],
                nameSimilarityHash,
                scratch
            );
            // A row without prefixed dimensions keeps the full hash in those bytes, as the row path does.
            MurmurHash3.Hash128 prefixedDimensionsHash = null;
            if (prefixedCount != null && prefixedCount[slot] > 0) {
                prefixedDimensionsHash = MurmurHash3.finalizeAlignedHash(
                    prefixedHash,
                    prefixedCount[slot] * FULL_HASH_BYTES_PER_DIMENSION,
                    prefixedState,
                    slot * MurmurHash3.STATE_SIZE
                );
            }
            return TsidBuilder.writeSingleBytePrefixTsid(prefixByte, prefixedDimensionsHash, fullHash);
        }
    }

    /**
     * The legacy layout: a name-similarity byte, then a value-similarity byte for the first value of
     * each distinct path, capped at {@link TsidBuilder#MAX_TSID_VALUE_SIMILARITY_FIELDS}.
     */
    private static final class MultiBytePrefix extends ColumnarTsidAccumulator {

        private final byte[] valueSimilarityBytes;
        private final int[] valueSimilarityCount;
        /** Path group that last contributed a byte, per slot; the dedup cursor. */
        private final int[] lastPathGroup;
        /** One slot's bytes, reused across slots; only {@code [0, emitted)} is ever read. */
        private final byte[] rowValueBytes = new byte[TsidBuilder.MAX_TSID_VALUE_SIMILARITY_FIELDS];

        MultiBytePrefix(int slotCount, @Nullable int[] rowToSlot) {
            super(slotCount, rowToSlot);
            this.valueSimilarityBytes = new byte[slotCount * TsidBuilder.MAX_TSID_VALUE_SIMILARITY_FIELDS];
            this.valueSimilarityCount = new int[slotCount];
            this.lastPathGroup = new int[slotCount];
            Arrays.fill(this.lastPathGroup, TsidBuilder.NO_PATH_GROUP);
        }

        @Override
        void addPrefixInput(
            int slot,
            long pathH1,
            long pathH2,
            long valueH1,
            long valueH2,
            int pathGroup,
            int prefixRank,
            boolean prefixedDimension
        ) {
            // Only the first value of each distinct path contributes, as the row path's sorted-order
            // skip-if-same-as-previous does.
            if (valueSimilarityCount[slot] < TsidBuilder.MAX_TSID_VALUE_SIMILARITY_FIELDS && pathGroup != lastPathGroup[slot]) {
                int idx = slot * TsidBuilder.MAX_TSID_VALUE_SIMILARITY_FIELDS + valueSimilarityCount[slot]++;
                valueSimilarityBytes[idx] = TsidBuilder.similarityByte(valueH1, valueH2, scratch);
                lastPathGroup[slot] = pathGroup;
            }
        }

        @Override
        BytesRef finish(int slot, int count, MurmurHash3.Hash128 fullHash) {
            byte nameSimilarityByte = TsidBuilder.similarityByte(finalizeNameHash(slot, count));
            int emitted = valueSimilarityCount[slot];
            System.arraycopy(valueSimilarityBytes, slot * TsidBuilder.MAX_TSID_VALUE_SIMILARITY_FIELDS, rowValueBytes, 0, emitted);
            return TsidBuilder.writeMultiBytePrefixTsid(nameSimilarityByte, rowValueBytes, emitted, fullHash);
        }
    }
}
