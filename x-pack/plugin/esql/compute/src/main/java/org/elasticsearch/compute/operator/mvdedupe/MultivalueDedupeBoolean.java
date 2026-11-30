/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.mvdedupe;

import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;

/**
 * Removes duplicate values from multivalued positions.
 */
public class MultivalueDedupeBoolean {
    /**
     * Ordinal assigned to {@code null}.
     */
    public static final int NULL_ORD = 0;
    /**
     * Ordinal assigned to {@code false}.
     */
    public static final int FALSE_ORD = 1;
    /**
     * Ordinal assigned to {@code true}.
     */
    public static final int TRUE_ORD = 2;

    private final BooleanBlock block;
    /** Whether {@link #block} may hold {@code null} elements, asked once: a block without them runs unchanged. */
    private final boolean nullElements;
    private boolean seenTrue;
    private boolean seenFalse;
    /** Whether {@link #readValues} saw a {@code null} element, which is kept once, as a value in its own right. */
    private boolean seenNull;

    public MultivalueDedupeBoolean(BooleanBlock block) {
        this.block = block;
        this.nullElements = block.mayHaveNullElements();
    }

    /** Is the one slot of a single-slot position, at {@code first}, a {@code null} element: is the position {@code [null]}? */
    private boolean loneNullElement(int first) {
        return nullElements && block.isNullElement(first);
    }

    /**
     * Dedupe values using an adaptive algorithm based on the size of the input list.
     */
    public BooleanBlock dedupeToBlock(BlockFactory blockFactory) {
        if (block.mvDeduplicated()) {
            block.incRef();
            return block;
        }
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(block.getPositionCount())) {
            for (int p = 0; p < block.getPositionCount(); p++) {
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                switch (count) {
                    case 0 -> builder.appendNull();
                    case 1 -> {
                        if (loneNullElement(first)) {
                            builder.beginPositionEntry().appendNullElement().endPositionEntry();
                        } else {
                            builder.appendBoolean(block.getBoolean(first));
                        }
                    }
                    default -> {
                        readValues(first, count);
                        writeValues(builder);
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Sort values from each position and write the results to a {@link Block}.
     */
    public BooleanBlock sortToBlock(BlockFactory blockFactory, boolean ascending) {
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(block.getPositionCount())) {
            for (int p = 0; p < block.getPositionCount(); p++) {
                int totalCount = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                switch (totalCount) {
                    case 0 -> builder.appendNull();
                    case 1 -> {
                        if (loneNullElement(first)) {
                            builder.beginPositionEntry().appendNullElement().endPositionEntry();
                        } else {
                            builder.appendBoolean(block.getBoolean(first));
                        }
                    }
                    default -> {
                        // null elements sort last ascending and first descending, as SORT places nulls
                        int nullCount = nullElements ? block.nullElementCount(p) : 0;
                        int valueCount = totalCount - nullCount;
                        int trueCount = countTrue(first, totalCount);
                        builder.beginPositionEntry();
                        if (ascending) {
                            writeValues(builder, false, 1, valueCount - trueCount);
                            writeValues(builder, true, valueCount - trueCount + 1, valueCount);
                            writeNullElements(builder, nullCount);
                        } else {
                            writeNullElements(builder, nullCount);
                            writeValues(builder, true, 1, trueCount);
                            writeValues(builder, false, trueCount + 1, valueCount);
                        }
                        builder.endPositionEntry();
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Dedupe values and build a {@link LongBlock} suitable for passing
     * as the grouping block to a {@link GroupingAggregatorFunction}.
     * @param everSeen array tracking if the values {@code false} and {@code true} are ever seen
     */
    public IntBlock hash(BlockFactory blockFactory, boolean[] everSeen) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(block.getPositionCount())) {
            for (int p = 0; p < block.getPositionCount(); p++) {
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                switch (count) {
                    case 0 -> {
                        everSeen[NULL_ORD] = true;
                        builder.appendInt(NULL_ORD);
                    }
                    case 1 -> {
                        if (loneNullElement(first)) {
                            // a lone null element groups as null does
                            everSeen[NULL_ORD] = true;
                            builder.appendInt(NULL_ORD);
                        } else {
                            builder.appendInt(hashOrd(everSeen, block.getBoolean(first)));
                        }
                    }
                    default -> {
                        readValues(first, count);
                        hashValues(everSeen, builder);
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Build a {@link BatchEncoder} which deduplicates values at each position
     * and then encodes the results into a {@code byte[]} which can be used for
     * things like hashing many fields together.
     */
    public BatchEncoder batchEncoder(int batchSize) {
        block.incRef();
        // up to three values a position: false, true and a null element
        return new BatchEncoder.Booleans(Math.max(3, batchSize)) {
            @Override
            protected void readNextBatch() {
                for (int position = firstPosition(); position < block.getPositionCount(); position++) {
                    if (hasCapacity(3) == false) {
                        return;
                    }
                    int count = block.getValueCount(position);
                    int first = block.getFirstValueIndex(position);
                    switch (count) {
                        case 0 -> encodeNull();
                        case 1 -> {
                            if (loneNullElement(first)) {
                                encodeNull();
                                continue;
                            }
                            boolean v = block.getBoolean(first);
                            startPosition();
                            encode(v);
                            endPosition();
                        }
                        default -> {
                            readValues(first, count);
                            startPosition();
                            encodeUniquedWork(this);
                            endPosition();
                        }
                    }
                }
            }

            @Override
            public void close() {
                block.decRef();
            }
        };
    }

    private void readValues(int first, int count) {
        int end = first + count;

        seenFalse = false;
        seenTrue = false;
        seenNull = false;
        if (nullElements) {
            for (int i = first; i < end; i++) {
                if (block.isNullElement(i)) {
                    seenNull = true;
                } else if (block.getBoolean(i)) {
                    seenTrue = true;
                } else {
                    seenFalse = true;
                }
            }
            return;
        }
        for (int i = first; i < end; i++) {
            if (block.getBoolean(i)) {
                seenTrue = true;
                if (seenFalse) {
                    break;
                }
            } else {
                seenFalse = true;
                if (seenTrue) {
                    break;
                }
            }
        }
    }

    private void writeValues(BooleanBlock.Builder builder) {
        if (seenNull) {
            // false, true, then the one null element, as the sorted values with nulls last
            builder.beginPositionEntry();
            if (seenFalse) {
                builder.appendBoolean(false);
            }
            if (seenTrue) {
                builder.appendBoolean(true);
            }
            builder.appendNullElement();
            builder.endPositionEntry();
            return;
        }
        if (seenFalse) {
            if (seenTrue) {
                builder.beginPositionEntry();
                builder.appendBoolean(false);
                builder.appendBoolean(true);
                builder.endPositionEntry();
            } else {
                builder.appendBoolean(false);
            }
        } else if (seenTrue) {
            builder.appendBoolean(true);
        } else {
            throw new IllegalStateException("didn't see true of false but counted values");
        }
    }

    private void hashValues(boolean[] everSeen, IntBlock.Builder builder) {
        if (seenNull) {
            // a null element joins the null group, beside the position's values
            everSeen[NULL_ORD] = true;
            if (seenFalse == false && seenTrue == false) {
                builder.appendInt(NULL_ORD);
                return;
            }
            builder.beginPositionEntry();
            builder.appendInt(NULL_ORD);
            if (seenFalse) {
                builder.appendInt(hashOrd(everSeen, false));
            }
            if (seenTrue) {
                builder.appendInt(hashOrd(everSeen, true));
            }
            builder.endPositionEntry();
            return;
        }
        if (seenFalse) {
            if (seenTrue) {
                builder.beginPositionEntry();
                builder.appendInt(hashOrd(everSeen, false));
                builder.appendInt(hashOrd(everSeen, true));
                builder.endPositionEntry();
            } else {
                builder.appendInt(hashOrd(everSeen, false));
            }
        } else if (seenTrue) {
            builder.appendInt(hashOrd(everSeen, true));
        } else {
            throw new IllegalStateException("didn't see true of false but counted values");
        }
    }

    private void encodeUniquedWork(BatchEncoder.Booleans encoder) {
        if (seenFalse) {
            encoder.encode(false);
        }
        if (seenTrue) {
            encoder.encode(true);
        }
        if (seenNull) {
            encoder.encodeNullValue();
        }
    }

    /**
     * Convert the boolean to an ordinal and track if it's been seen in {@code everSeen}.
     */
    public static int hashOrd(boolean[] everSeen, boolean b) {
        if (b) {
            everSeen[TRUE_ORD] = true;
            return TRUE_ORD;
        }
        everSeen[FALSE_ORD] = true;
        return FALSE_ORD;
    }

    private int countTrue(int first, int count) {
        int trueCount = 0;
        int end = first + count;
        for (int i = first; i < end; i++) {
            if ((nullElements == false || block.isNullElement(i) == false) && block.getBoolean(i)) {
                trueCount++;
            }
        }
        return trueCount;
    }

    private static void writeNullElements(BooleanBlock.Builder builder, int count) {
        for (int i = 0; i < count; i++) {
            builder.appendNullElement();
        }
    }

    private void writeValues(BooleanBlock.Builder builder, boolean value, int startIndex, int endIndex) {
        for (int i = startIndex; i <= endIndex; i++) {
            builder.appendBoolean(value);
        }
    }
}
