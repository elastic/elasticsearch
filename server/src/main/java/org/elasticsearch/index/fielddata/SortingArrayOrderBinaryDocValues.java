/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.fielddata;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.index.mapper.FieldArrayContext;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;

import java.io.IOException;

/**
 * Reader for the high-cardinality columnar {@code ArrayOrderInlineNull} binary doc-values format, where values are stored in document
 * (array) order with inline {@code null} markers and no {@code .offsets} sidecar. Per document the on-disk layout is:
 * <ul>
 *   <li>{@code .counts} absent &rarr; the field is absent for this document</li>
 *   <li>{@code .counts} present, binary absent &rarr; an all-null or empty array: zero non-null values to expose</li>
 *   <li>{@code .counts == 1}, binary present &rarr; a single non-null value stored raw</li>
 *   <li>{@code .counts >= 2}, binary present &rarr; {@code [len+1][val]...} slots, where {@code len+1 == 0} marks a (dropped) null</li>
 * </ul>
 * The reader advances on {@code .counts} so an all-null or empty array (counts present, binary absent) is handled correctly.
 * <p>
 * The reader keeps its scratch space for its lifetime. The scratch grows with the largest number of non-null values that the reader has
 * returned for one document, not with the number of stored slots.
 */
public final class SortingArrayOrderBinaryDocValues extends SortingBinaryDocValues {

    private final BinaryDocValues binary;
    private final NumericDocValues counts;
    private final ByteArrayStreamInput in = new ByteArrayStreamInput();

    public SortingArrayOrderBinaryDocValues(BinaryDocValues binary, NumericDocValues counts) {
        this.binary = binary;
        this.counts = counts;
    }

    public static SortingArrayOrderBinaryDocValues from(LeafReader leafReader, String valuesFieldName) throws IOException {
        // ArrayOrder expects no offsets to be stored
        assert leafReader.getFieldInfos().fieldInfo(FieldArrayContext.offsetsFieldName(valuesFieldName)) == null
            : "ArrayOrderInlineNull field [" + valuesFieldName + "] must not have an .offsets sidecar";
        BinaryDocValues binary = DocValues.getBinary(leafReader, valuesFieldName);
        String countsFieldName = valuesFieldName + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        NumericDocValues counts = leafReader.getNumericDocValues(countsFieldName);
        return new SortingArrayOrderBinaryDocValues(binary, counts);
    }

    @Override
    public long bytesToCharge() {
        return binary instanceof BytesChargeable estimator ? estimator.bytesToCharge() : TrackingBinaryDocValues.ESTIMATED_SIZE;
    }

    @Override
    public boolean advanceExact(int doc) throws IOException {
        // No values
        if (counts == null || counts.advanceExact(doc) == false) {
            count = 0;
            return false;
        }

        int slotCount = Math.toIntExact(counts.longValue());

        // all-null array (slotCount nulls) or empty array (slotCount == 0): no non-null values to iterate
        if (binary.advanceExact(doc) == false) {
            count = 0;
            return false;
        }

        BytesRef bytes = binary.binaryValue();

        if (slotCount == 1) {
            // single non-null value stored raw (a lone null writes no binary blob, handled by the binary-absent branch above)
            count = 1;
            grow();
            values[0].copyBytes(bytes.bytes, bytes.offset, bytes.length);
            sort();
            return true;
        }

        // two or more slots: [len+1][val]..., where len+1 == 0 marks a null we drop.
        in.reset(bytes.bytes, bytes.offset, bytes.length);
        int nonNull = 0;
        for (int i = 0; i < slotCount; i++) {
            int encodedLength = in.readVInt();
            if (encodedLength == 0) {
                continue; // null slot
            }
            int length = encodedLength - 1;
            int offset = in.getPosition();
            if (nonNull == values.length) {
                growToFitRemainingSlots(nonNull, offset + length, slotCount - i - 1);
            }
            values[nonNull].copyBytes(bytes.bytes, offset, length);
            in.setPosition(offset + length);
            nonNull++;
        }
        count = nonNull;
        sort();
        return nonNull > 0;
    }

    /**
     * Grows the scratch to hold the {@code retained} values already copied, the value being copied, and the non-null values in the
     * {@code remainingSlots} slots that follow it. Leaves the stream after those slots, so the caller must set the position again.
     *
     * @param nextSlotPosition stream position of the slot that follows the value being copied
     */
    private void growToFitRemainingSlots(int retained, int nextSlotPosition, int remainingSlots) throws IOException {
        in.setPosition(nextSlotPosition);
        count = retained + 1 + countRemainingNonNull(remainingSlots);
        grow();
    }

    /**
     * Counts the non-null values in the next {@code remainingSlots} slots, starting at the stream position. Leaves the stream after
     * those slots.
     */
    private int countRemainingNonNull(int remainingSlots) throws IOException {
        int nonNull = 0;
        for (int i = 0; i < remainingSlots; i++) {
            int encodedLength = in.readVInt();
            if (encodedLength != 0) {
                nonNull++;
                in.skipBytes(encodedLength - 1);
            }
        }
        return nonNull;
    }
}
