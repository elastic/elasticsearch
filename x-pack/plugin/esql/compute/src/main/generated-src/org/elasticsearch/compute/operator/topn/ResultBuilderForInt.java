/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;

/**
 * Builds the resulting {@link IntBlock} for some column in a top-n.
 * This class is generated. Edit {@code X-ResultBuilder.java.st} instead.
 */
class ResultBuilderForInt implements ResultBuilder {
    private final IntBlock.Builder builder;

    private final boolean inKey;

    private final TopNEncoder encoder;

    /**
     * The value previously set by {@link #decodeKey}.
     */
    private int key;

    ResultBuilderForInt(BlockFactory blockFactory, TopNEncoder encoder, boolean inKey, int initialSize) {
        this.encoder = encoder;
        this.inKey = inKey;
        this.builder = blockFactory.newIntBlockBuilder(initialSize);
    }

    @Override
    public void decodeKey(BytesRef keys, boolean asc) {
        assert inKey;
        key = encoder.toSortable(asc).decodeInt(keys);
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
                    builder.appendInt(readValueFromValues(values));
                }
            }
            builder.endPositionEntry();
            return;
        }
        switch (count) {
            case 0 -> {
                builder.appendNull();
            }
            case 1 -> builder.appendInt(inKey ? key : readValueFromValues(values));
            default -> {
                builder.beginPositionEntry();
                for (int i = 0; i < count; i++) {
                    builder.appendInt(readValueFromValues(values));
                }
                builder.endPositionEntry();
            }
        }
    }

    private int readValueFromValues(BytesRef values) {
        return TopNEncoder.DEFAULT_UNSORTABLE.decodeInt(values);
    }

    @Override
    public IntBlock build() {
        return builder.build();
    }

    @Override
    public long estimatedBytes() {
        return builder.estimatedBytes();
    }

    @Override
    public String toString() {
        return "ResultBuilderForInt[inKey=" + inKey + "]";
    }

    @Override
    public void close() {
        builder.close();
    }
}
