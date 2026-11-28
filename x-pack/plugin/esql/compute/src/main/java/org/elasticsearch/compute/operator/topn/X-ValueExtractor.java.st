/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

$if(BytesRef)$
import org.apache.lucene.util.BytesRef;
$endif$
import org.elasticsearch.compute.data.$Type$Block;
import org.elasticsearch.compute.data.$Type$Vector;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;

/**
 * Extracts non-sort-key values for top-n from their {@link $Type$Block}s.
 * This class is generated. Edit {@code X-KeyExtractor.java.st} instead.
 */
abstract class ValueExtractorFor$Type$ implements ValueExtractor {
    static ValueExtractorFor$Type$ extractorFor(TopNEncoder encoder, boolean inKey, $Type$Block block) {
        $Type$Vector vector = block.asVector();
        if (vector != null) {
            return new ValueExtractorFor$Type$.ForVector(encoder, inKey, vector);
        }
        return new ValueExtractorFor$Type$.ForBlock(encoder, inKey, block);
    }

$if(BytesRef)$
    private final TopNEncoder encoder;

    protected final BytesRef scratch = new BytesRef();
$endif$

    protected final boolean inKey;

    ValueExtractorFor$Type$(TopNEncoder encoder, boolean inKey) {
$if(BytesRef)$
        this.encoder = encoder.toUnsortable();
$else$
        assert encoder.toUnsortable() == TopNEncoder.DEFAULT_UNSORTABLE : encoder.toString();
$endif$
        this.inKey = inKey;
    }

    protected final void writeCount(BreakingBytesRefBuilder values, int count) {
        TopNEncoder.DEFAULT_UNSORTABLE.encodeVInt(count, values);
    }

    protected final void actualWriteValue(BreakingBytesRefBuilder values, $type$ value) {
$if(BytesRef)$
        encoder.encodeBytesRef(value, values);
$else$
        TopNEncoder.DEFAULT_UNSORTABLE.encode$Type$(value, values);
$endif$
    }

    static class ForVector extends ValueExtractorFor$Type$ {
        private final $Type$Vector vector;

        ForVector(TopNEncoder encoder, boolean inKey, $Type$Vector vector) {
            super(encoder, inKey);
            this.vector = vector;
        }

        @Override
        public void writeValue(BreakingBytesRefBuilder values, int position) {
            writeCount(values, 1);
            if (inKey) {
                // will read results from the key
                return;
            }
$if(BytesRef)$
            actualWriteValue(values, vector.get$Type$(position, scratch));
$else$
            actualWriteValue(values, vector.get$Type$(position));
$endif$
        }
    }

    static class ForBlock extends ValueExtractorFor$Type$ {
        private final $Type$Block block;
        /** Whether {@link #block} may hold {@code null} elements, asked once: a block without them runs unchanged. */
        private final boolean nullElements;

        /**
         * A position holding {@code null} elements is written as the negated count, then a flag per slot and the value
         * of each slot that is not a {@code null} element. A position without them is written as before, so its
         * encoding is unchanged. Never read from the key: the key of such a position has no {@code null} elements.
         */
        private void writeValueWithNullElements(BreakingBytesRefBuilder values, int position, int size) {
            writeCount(values, -size);
            int start = block.getFirstValueIndex(position);
            for (int i = start; i < start + size; i++) {
                boolean nullElement = block.isNullElement(i);
                TopNEncoder.DEFAULT_UNSORTABLE.encodeBoolean(nullElement, values);
                if (nullElement == false) {
$if(BytesRef)$
                    actualWriteValue(values, block.getBytesRef(i, scratch));
$else$
                    actualWriteValue(values, block.get$Type$(i));
$endif$
                }
            }
        }

        ForBlock(TopNEncoder encoder, boolean inKey, $Type$Block block) {
            super(encoder, inKey);
            this.block = block;
            this.nullElements = block.mayHaveNullElements();
        }

        @Override
        public void writeValue(BreakingBytesRefBuilder values, int position) {
            int size = block.getValueCount(position);
            if (nullElements && block.nullElementCount(position) > 0) {
                writeValueWithNullElements(values, position, size);
                return;
            }
            writeCount(values, size);
            if (size == 1 && inKey) {
                // Will read results from the key
                return;
            }
            int start = block.getFirstValueIndex(position);
            int end = start + size;
            for (int i = start; i < end; i++) {
$if(BytesRef)$
                actualWriteValue(values, block.getBytesRef(i, scratch));
$else$
                actualWriteValue(values, block.get$Type$(i));
$endif$
            }
        }
    }
}
