/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.read;

import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.BlockLoader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;

public class SingletonOrdinalsBuilder implements BlockLoader.SingletonOrdinalsBuilder, Releasable, Block.Builder {
    private final BlockFactory blockFactory;
    private final SortedDocValues docValues;
    private int minOrd = Integer.MAX_VALUE;
    private int maxOrd = Integer.MIN_VALUE;
    private final int[] ords;
    private int[] pooledOrds;
    private final int expectedCount;
    private final boolean isDense;
    private int count;
    private int nullCount;

    public SingletonOrdinalsBuilder(BlockFactory blockFactory, SortedDocValues docValues, int count, boolean isDense) {
        this.blockFactory = blockFactory;
        this.docValues = docValues;
        this.expectedCount = count;
        this.ords = blockFactory.acquireInts(count);
        this.pooledOrds = ords;
        this.isDense = isDense;
    }

    @Override
    public SingletonOrdinalsBuilder appendNull() {
        assert isDense == false;
        ords[count++] = -1; // real ords can't be < 0, so we use -1 as null
        nullCount++;
        return this;
    }

    @Override
    public SingletonOrdinalsBuilder appendOrd(int ord) {
        ords[count++] = ord;
        minOrd = Math.min(minOrd, ord);
        maxOrd = Math.max(maxOrd, ord);
        return this;
    }

    @Override
    public BlockLoader.SingletonOrdinalsBuilder appendOrds(int[] values, int from, int length, int minOrd, int maxOrd) {
        System.arraycopy(values, from, ords, count, length);
        this.count += length;
        this.minOrd = Math.min(this.minOrd, minOrd);
        this.maxOrd = Math.max(this.maxOrd, maxOrd);
        return this;
    }

    @Override
    public BlockLoader.SingletonOrdinalsBuilder appendOrds(int ord, int length) {
        Arrays.fill(ords, count, count + length, ord);
        this.minOrd = Math.min(this.minOrd, ord);
        this.maxOrd = Math.max(this.maxOrd, ord);
        this.count += length;
        return this;
    }

    @Override
    public SingletonOrdinalsBuilder beginPositionEntry() {
        throw new UnsupportedOperationException("should only have one value per doc");
    }

    @Override
    public SingletonOrdinalsBuilder endPositionEntry() {
        throw new UnsupportedOperationException("should only have one value per doc");
    }

    private BytesRefBlock tryBuildConstantBlock() {
        if (minOrd != maxOrd || nullCount != 0) {
            return null;
        }
        final BytesRef v;
        try {
            v = docValues.lookupOrd(minOrd);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to lookup ordinals", e);
        }
        BytesRefVector bytes = null;
        IntVector ordinals = null;
        boolean success = false;
        try {
            bytes = blockFactory.newConstantBytesRefVector(v, 1);
            ordinals = blockFactory.newConstantIntVector(0, expectedCount);
            // Ideally, we would return a ConstantBytesRefVector, but we return an ordinal constant block instead
            // to ensure ordinal optimizations are applied when constant optimization is not available.
            final var result = new OrdinalBytesRefBlock(ordinals.asBlock(), bytes);
            success = true;
            return result;
        } finally {
            if (success == false) {
                Releasables.close(bytes, ordinals);
            }
        }
    }

    private BytesRefBlock buildOrdinalFromRange() {
        final int valueCount = maxOrd - minOrd + 1;
        final int[] newOrds = blockFactory.acquireInts(valueCount);
        final BytesRefVector dictionary;
        try {
            Arrays.fill(newOrds, 0, valueCount, -1);
            // Re-mapping ordinals to be more space-efficient:
            if (nullCount == 0) {
                for (int i = 0; i < expectedCount; i++) {
                    newOrds[ords[i] - minOrd] = 0;
                }
            } else {
                for (int i = 0; i < expectedCount; i++) {
                    int ord = ords[i];
                    if (ord != -1) {
                        newOrds[ord - minOrd] = 0;
                    }
                }
            }
            // Resolve the terms and map each used ordinal to its dictionary index.
            BytesRef firstTerm = docValues.lookupOrd(minOrd);
            long byteHint = (long) valueCount * Math.max(1, firstTerm.length);
            try (BytesRefVector.Builder dict = blockFactory.newBytesRefVectorBuilder(valueCount, byteHint)) {
                dict.appendBytesRef(firstTerm);
                int nextOrd = 1;
                for (int i = 1; i < valueCount; i++) {
                    if (newOrds[i] != -1) {
                        newOrds[i] = nextOrd++;
                        dict.appendBytesRef(docValues.lookupOrd(i + minOrd));
                    }
                }
                if (nullCount == 0) {
                    for (int i = 0; i < expectedCount; i++) {
                        ords[i] = newOrds[ords[i] - minOrd];
                    }
                } else {
                    for (int i = 0; i < expectedCount; i++) {
                        int ord = ords[i];
                        if (ord != -1) {
                            ords[i] = newOrds[ord - minOrd];
                        }
                    }
                }
                dictionary = dict.build();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("error resolving ordinals", e);
        } finally {
            blockFactory.recycleInts(newOrds);
        }
        return buildOrdinalBlock(dictionary);
    }

    /**
     * Sorts the runs of equal ordinals and replaces each ordinal with its position among the distinct ordinals.
     */
    private BytesRefVector buildDictionaryFromRuns() {
        final int[] dict = blockFactory.acquireInts(expectedCount);
        try {
            int runs = 0;
            int prev = -1;
            for (int i = 0; i < expectedCount; i++) {
                int ord = ords[i];
                if (ord != prev && ord != -1) {
                    dict[runs++] = prev = ord;
                }
            }
            Arrays.sort(dict, 0, runs);
            int size = 0;
            prev = -1;
            for (int i = 0; i < runs; i++) {
                if (dict[i] != prev) {
                    dict[size++] = prev = dict[i];
                }
            }
            prev = -1;
            int index = -1;
            for (int i = 0; i < expectedCount; i++) {
                int ord = ords[i];
                if (ord != prev) {
                    prev = ord;
                    index = ord == -1 ? -1 : branchlessSearch(dict, size, ord);
                }
                ords[i] = index;
            }
            BytesRef firstTerm = docValues.lookupOrd(dict[0]);
            long byteHint = (long) size * Math.max(1, firstTerm.length);
            try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(size, byteHint)) {
                builder.appendBytesRef(firstTerm);
                for (int i = 1; i < size; i++) {
                    builder.appendBytesRef(docValues.lookupOrd(dict[i]));
                }
                return builder.build();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("error resolving ordinals", e);
        } finally {
            blockFactory.recycleInts(dict);
        }
    }

    static int branchlessSearch(int[] sorted, int size, int key) {
        int lo = 0;
        int len = size;
        while (len > 1) {
            int half = len >>> 1;
            lo += sorted[lo + half] <= key ? half : 0;
            len -= half;
        }
        return lo;
    }

    private BytesRefBlock buildOrdinalBlock(BytesRefVector dictionary) {
        IntBlock ordinalBlock = null;
        OrdinalBytesRefBlock result = null;
        try {
            if (nullCount == 0) {
                // Reuse the ords array as the vector's backing array.
                IntVector ordinalVector = blockFactory.newIntArrayVector(ords, expectedCount, (long) ords.length * Integer.BYTES);
                pooledOrds = null;
                ordinalVector.enablePooling();
                ordinalBlock = ordinalVector.asBlock();
            } else {
                try (IntBlock.Builder ordinalsBuilder = blockFactory.newIntBlockBuilder(expectedCount, true)) {
                    for (int i = 0; i < expectedCount; i++) {
                        int ord = ords[i];
                        if (ord == -1) {
                            ordinalsBuilder.appendNull();
                        } else {
                            ordinalsBuilder.appendInt(ord);
                        }
                    }
                    ordinalBlock = ordinalsBuilder.build();
                }
            }
            result = new OrdinalBytesRefBlock(ordinalBlock, dictionary);
            return result;
        } finally {
            if (result == null) {
                Releasables.close(ordinalBlock, dictionary);
            }
        }
    }

    private BytesRefBlock buildAllNulls() {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(expectedCount)) {
            for (int i = 0; i < expectedCount; i++) {
                builder.appendNull();
            }
            return builder.build();
        }
    }

    private BytesRefBlock flatten(BytesRefVector dictionary) {
        long byteHint = dictionary.estimateTotalValueBytes() * (expectedCount - nullCount) / dictionary.getPositionCount();
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(expectedCount, byteHint)) {
            var scratch = new PagedBytesCursor();
            for (int i = 0; i < expectedCount; i++) {
                int ord = ords[i];
                if (ord == -1) {
                    builder.appendNull();
                } else {
                    builder.append(dictionary.get(ord, scratch));
                }
            }
            return builder.build();
        }
    }

    @Override
    public long estimatedBytes() {
        /*
         * This is a *terrible* estimate because we have no idea how big the values in the ordinals are.
         * It's also over-estimated for cases where we build ordinal blocks with sparse ordinals.
         */
        long overhead = shouldUseRangeOrdinals() ? 5 : 20;
        return expectedCount * overhead;
    }

    @Override
    public BytesRefBlock build() {
        if (count != expectedCount) {
            assert false : "expected " + expectedCount + " values but got " + count;
            throw new IllegalStateException("expected " + expectedCount + " values but got " + count);
        }
        if (minOrd > maxOrd) {
            return buildAllNulls();
        }
        var constantBlock = tryBuildConstantBlock();
        if (constantBlock != null) {
            return constantBlock;
        }
        if (shouldUseRangeOrdinals()) {
            return buildOrdinalFromRange();
        }
        BytesRefVector dict = buildDictionaryFromRuns();
        if (OrdinalBytesRefBlock.isDense(expectedCount - nullCount, dict.getPositionCount())) {
            return buildOrdinalBlock(dict);
        } else {
            try (dict) {
                return flatten(dict);
            }
        }
    }

    boolean shouldUseRangeOrdinals() {
        if (minOrd <= maxOrd) {
            int numOrds = maxOrd - minOrd + 1;
            return OrdinalBytesRefBlock.isDense(expectedCount - nullCount, numOrds);
        } else {
            return false;
        }
    }

    @Override
    public void close() {
        if (pooledOrds != null) {
            blockFactory.recycleInts(pooledOrds);
            pooledOrds = null;
        }
    }

    @Override
    public Block.Builder copyFrom(Block block, int beginInclusive, int endExclusive) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Block.Builder mvOrdering(Block.MvOrdering mvOrdering) {
        throw new UnsupportedOperationException();
    }
}
