/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;

/**
 * Builds the resulting {@link DoubleBlock} for some column in a top-n.
 * This class is generated. Edit {@code X-ResultBuilder.java.st} instead.
 */
class ResultBuilderForDouble implements ResultBuilder {
    private final DoubleBlock.Builder builder;

    private final boolean inKey;

    private final TopNEncoder encoder;

    /**
     * The value previously set by {@link #decodeKey}.
     */
    private double key;

    ResultBuilderForDouble(BlockFactory blockFactory, TopNEncoder encoder, boolean inKey, int initialSize) {
        this.encoder = encoder;
        this.inKey = inKey;
        this.builder = blockFactory.newDoubleBlockBuilder(initialSize);
    }

    @Override
    public void decodeKey(BytesRef keys, boolean asc) {
        assert inKey;
        key = encoder.toSortable(asc).decodeDouble(keys);
    }

    @Override
    public void decodeValue(BytesRef values) {
        int count = TopNEncoder.DEFAULT_UNSORTABLE.decodeVInt(values);
        if (count < 0) {
            // a position holding null elements: a flag per slot, and the value of each slot that is not one
            builder.beginPositionEntry();
            for (int i = 0; i < -count; i++) {
                if (TopNEncoder.DEFAULT_UNSORTABLE.decodeBoolean(values)) {
                    builder.appendNullElement();
                } else {
                    builder.appendDouble(readValueFromValues(values));
                }
            }
            builder.endPositionEntry();
            return;
        }
        switch (count) {
            case 0 -> {
                builder.appendNull();
            }
            case 1 -> builder.appendDouble(inKey ? key : readValueFromValues(values));
            default -> {
                builder.beginPositionEntry();
                for (int i = 0; i < count; i++) {
                    builder.appendDouble(readValueFromValues(values));
                }
                builder.endPositionEntry();
            }
        }
    }

    private double readValueFromValues(BytesRef values) {
        return TopNEncoder.DEFAULT_UNSORTABLE.decodeDouble(values);
    }

    @Override
    public DoubleBlock build() {
        return builder.build();
    }

    @Override
    public long estimatedBytes() {
        return builder.estimatedBytes();
    }

    @Override
    public String toString() {
        return "ResultBuilderForDouble[inKey=" + inKey + "]";
    }

    @Override
    public void close() {
        builder.close();
    }
}
