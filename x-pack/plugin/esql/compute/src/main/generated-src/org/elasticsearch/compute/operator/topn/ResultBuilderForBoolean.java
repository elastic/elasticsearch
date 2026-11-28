/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;

/**
 * Builds the resulting {@link BooleanBlock} for some column in a top-n.
 * This class is generated. Edit {@code X-ResultBuilder.java.st} instead.
 */
class ResultBuilderForBoolean implements ResultBuilder {
    private final BooleanBlock.Builder builder;

    private final boolean inKey;

    private final TopNEncoder encoder;

    /**
     * The value previously set by {@link #decodeKey}.
     */
    private boolean key;

    ResultBuilderForBoolean(BlockFactory blockFactory, TopNEncoder encoder, boolean inKey, int initialSize) {
        this.encoder = encoder;
        this.inKey = inKey;
        this.builder = blockFactory.newBooleanBlockBuilder(initialSize);
    }

    @Override
    public void decodeKey(BytesRef keys, boolean asc) {
        assert inKey;
        key = encoder.toSortable(asc).decodeBoolean(keys);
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
                    builder.appendBoolean(readValueFromValues(values));
                }
            }
            builder.endPositionEntry();
            return;
        }
        switch (count) {
            case 0 -> {
                builder.appendNull();
            }
            case 1 -> builder.appendBoolean(inKey ? key : readValueFromValues(values));
            default -> {
                builder.beginPositionEntry();
                for (int i = 0; i < count; i++) {
                    builder.appendBoolean(readValueFromValues(values));
                }
                builder.endPositionEntry();
            }
        }
    }

    private boolean readValueFromValues(BytesRef values) {
        return TopNEncoder.DEFAULT_UNSORTABLE.decodeBoolean(values);
    }

    @Override
    public BooleanBlock build() {
        return builder.build();
    }

    @Override
    public long estimatedBytes() {
        return builder.estimatedBytes();
    }

    @Override
    public String toString() {
        return "ResultBuilderForBoolean[inKey=" + inKey + "]";
    }

    @Override
    public void close() {
        builder.close();
    }
}
