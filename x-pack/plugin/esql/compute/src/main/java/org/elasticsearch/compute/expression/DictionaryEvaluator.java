/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.expression;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;

/**
 * Evaluates an expression whose inputs are all bytes columns once per distinct combination of their dictionary entries when
 * every input comes dictionary encoded, and answers a dictionary over the rows. Labels and label containers repeat on many
 * rows (one series spans every step), so this runs the expression once per series rather than once per row.
 * <p>
 * Inputs that share one ordinals vector (an earlier result of this evaluator over the same column) line up entry by entry
 * and need no hashing. Otherwise the rows' ordinal tuples are hashed and the expression runs once per distinct tuple, as
 * long as there are at most half as many tuples as rows.
 */
public final class DictionaryEvaluator implements ExpressionEvaluator {
    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(DictionaryEvaluator.class);

    /**
     * @param channels the channels the expression reads, all of them bytes
     */
    public record Factory(ExpressionEvaluator.Factory inner, int[] channels) implements ExpressionEvaluator.Factory {
        public Factory(ExpressionEvaluator.Factory inner, int channel) {
            this(inner, new int[] { channel });
        }

        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new DictionaryEvaluator(inner.get(context), channels, context);
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return inner.eagerEvalSafeInLazy();
        }

        @Override
        public String toString() {
            return "Dictionary[" + inner + "]";
        }
    }

    private final ExpressionEvaluator inner;
    private final int[] channels;
    private final DriverContext context;

    private DictionaryEvaluator(ExpressionEvaluator inner, int[] channels, DriverContext context) {
        this.inner = inner;
        this.channels = channels;
        this.context = context;
    }

    @Override
    public Block eval(Page page) {
        OrdinalBytesRefVector[] inputs = dictionaryInputs(page);
        if (inputs != null) {
            Block result = aligned(inputs) ? evalAligned(page, inputs) : evalTuples(page, inputs);
            if (result != null) {
                return result;
            }
        }
        return inner.eval(page);
    }

    private boolean retainedInput;

    private OrdinalBytesRefVector[] dictionaryInputs(Page page) {
        retainedInput = false;
        OrdinalBytesRefVector[] inputs = new OrdinalBytesRefVector[channels.length];
        for (int i = 0; i < channels.length; i++) {
            if (page.getBlock(channels[i]) instanceof BytesRefBlock bytes) {
                OrdinalBytesRefBlock ordinals = bytes.asOrdinals();
                if (ordinals != null && (inputs[i] = ordinals.asVector()) != null) {
                    retainedInput |= ordinals.isRetained();
                    continue;
                }
            }
            return null;
        }
        return inputs;
    }

    private static boolean aligned(OrdinalBytesRefVector[] inputs) {
        IntVector ordinals = inputs[0].getOrdinalsVector();
        int size = inputs[0].getDictionaryVector().getPositionCount();
        for (int i = 1; i < inputs.length; i++) {
            if (inputs[i].getOrdinalsVector() != ordinals || inputs[i].getDictionaryVector().getPositionCount() != size) {
                return false;
            }
        }
        return true;
    }

    /**
     * All inputs index one ordinals vector, so entry {@code e} of every dictionary belongs to the same rows.
     */
    private Block evalAligned(Page page, OrdinalBytesRefVector[] inputs) {
        if (inputs[0].isDense() == false) {
            return null;
        }
        BytesRefVector[] entries = new BytesRefVector[inputs.length];
        for (int i = 0; i < inputs.length; i++) {
            entries[i] = inputs[i].getDictionaryVector();
            entries[i].incRef();
        }
        IntVector ordinals = inputs[0].getOrdinalsVector();
        ordinals.incRef();
        return evalEntries(page, entries, ordinals);
    }

    /**
     * Inputs with their own ordinals: hash the rows' ordinal tuples and run the expression once per distinct tuple.
     */
    private Block evalTuples(Page page, OrdinalBytesRefVector[] inputs) {
        int positions = page.getPositionCount();
        if (positions < 10) {
            return null;
        }
        long[] radix = new long[inputs.length];
        long combinations = 1;
        for (int i = inputs.length - 1; i >= 0; i--) {
            radix[i] = combinations;
            long size = inputs[i].getDictionaryVector().getPositionCount();
            if (size != 0 && combinations > Long.MAX_VALUE / size) {
                return null;
            }
            combinations *= Math.max(size, 1);
        }
        int maxDistinct = positions / 2;
        int[][] firstOrdinals = new int[inputs.length][];
        IntVector ids = null;
        try (LongHash hash = new LongHash(Math.min(maxDistinct, 1024), context.bigArrays())) {
            try (IntVector.FixedBuilder builder = context.blockFactory().newIntVectorFixedBuilder(positions)) {
                for (int i = 0; i < inputs.length; i++) {
                    firstOrdinals[i] = new int[Math.min(maxDistinct, 1024)];
                }
                for (int p = 0; p < positions; p++) {
                    long key = 0;
                    for (int i = 0; i < inputs.length; i++) {
                        key += inputs[i].getOrdinalsVector().getInt(p) * radix[i];
                    }
                    long id = hash.add(key);
                    if (id >= 0) {
                        if (id >= maxDistinct) {
                            return null;
                        }
                        for (int i = 0; i < inputs.length; i++) {
                            if (id >= firstOrdinals[i].length) {
                                firstOrdinals[i] = Arrays.copyOf(
                                    firstOrdinals[i],
                                    (int) Math.min(maxDistinct, firstOrdinals[i].length * 2L)
                                );
                            }
                            firstOrdinals[i][(int) id] = inputs[i].getOrdinalsVector().getInt(p);
                        }
                    } else {
                        id = -1 - id;
                    }
                    builder.appendInt((int) id);
                }
                ids = builder.build();
            }
            int distinct = (int) hash.size();
            BytesRefVector[] entries = new BytesRefVector[inputs.length];
            try {
                for (int i = 0; i < inputs.length; i++) {
                    entries[i] = inputs[i].getDictionaryVector().filter(false, firstOrdinals[i], 0, distinct);
                }
            } catch (Exception e) {
                Releasables.closeExpectNoException(ids);
                Releasables.closeExpectNoException(entries);
                throw e;
            }
            IntVector result = ids;
            ids = null;
            return evalEntries(page, entries, result);
        } finally {
            Releasables.closeExpectNoException(ids);
        }
    }

    /**
     * Runs the expression over one row per entry and maps the answers back onto the rows. Takes ownership of
     * {@code entries} and {@code rows}.
     */
    private Block evalEntries(Page page, BytesRefVector[] entries, IntVector rows) {
        int size = entries[0].getPositionCount();
        Block[] blocks = new Block[page.getBlockCount()];
        Page entryPage = null;
        try {
            for (int i = 0; i < channels.length; i++) {
                blocks[channels[i]] = entries[i].asBlock();
                entries[i] = null;
            }
            for (int b = 0; b < blocks.length; b++) {
                if (blocks[b] == null) {
                    blocks[b] = context.blockFactory().newConstantNullBlock(size);
                }
            }
            entryPage = new Page(size, blocks);
            blocks = null;
            try (Block perEntry = inner.eval(entryPage)) {
                if (perEntry instanceof BytesRefBlock result && result.asVector() != null) {
                    rows.incRef();
                    result.asVector().incRef();
                    OrdinalBytesRefVector out = new OrdinalBytesRefVector(rows, result.asVector());
                    return (retainedInput ? out.retain() : out).asBlock();
                }
                int positions = rows.getPositionCount();
                int[] positionsArray = new int[positions];
                for (int p = 0; p < positions; p++) {
                    positionsArray[p] = rows.getInt(p);
                }
                return perEntry.filter(true, positionsArray, 0, positions);
            }
        } finally {
            Releasables.closeExpectNoException(rows);
            Releasables.closeExpectNoException(entries);
            if (entryPage != null) {
                entryPage.releaseBlocks();
            }
            if (blocks != null) {
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    @Override
    public long baseRamBytesUsed() {
        return BASE_RAM_BYTES_USED + inner.baseRamBytesUsed();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(inner);
    }

    @Override
    public String toString() {
        return "Dictionary[" + inner + "]";
    }
}
