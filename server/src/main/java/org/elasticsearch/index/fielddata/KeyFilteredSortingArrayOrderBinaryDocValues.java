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
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Reader for the {@link MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull} binary doc-values format that filters slots by a target
 * key and returns the matching values in sorted order, compatible with fielddata and block-loading consumers.
 * <p>
 * Values are stored in document order using the uniform {@code [valueLen+1][key\0value]} encoding; a prefix of {@code 0} marks a null slot
 * ({@code [0][key\0]}). This reader discards nulls and slots whose key does not match {@code targetKey}, then sorts the remaining values.
 * <p>
 * A reader created with {@link #allKeys} keeps the non-null slots of every key instead. The result is the sorted distinct values of the
 * whole field, which is how the root of a flattened field reads its values.
 * <p>
 * The reader keeps its scratch space for its lifetime. The scratch grows with the largest number of retained values that the reader has
 * returned for one document, not with the number of stored slots. Null slots and slots of other keys do not add to it.
 */
public final class KeyFilteredSortingArrayOrderBinaryDocValues extends SortingBinaryDocValues {

    private final BinaryDocValues binary;
    private final NumericDocValues counts;
    private final BytesRef targetKey;
    private final ByteArrayStreamInput in = new ByteArrayStreamInput();

    private KeyFilteredSortingArrayOrderBinaryDocValues(BinaryDocValues binary, NumericDocValues counts, @Nullable BytesRef targetKey) {
        this.binary = binary;
        this.counts = counts;
        this.targetKey = targetKey;
    }

    /**
     * Reads the values of every key, which is how the root of a flattened field reads its values. The values of a document are the
     * non-null values of all keys, sorted and distinct.
     */
    public static KeyFilteredSortingArrayOrderBinaryDocValues allKeys(BinaryDocValues binary, NumericDocValues counts) {
        return new KeyFilteredSortingArrayOrderBinaryDocValues(binary, counts, null);
    }

    /**
     * Reads the values of one key, which is how a keyed sub-field of a flattened field reads its values. The key is copied, so later
     * changes to {@code targetKey} do not change which slots match.
     */
    public static KeyFilteredSortingArrayOrderBinaryDocValues forKey(BinaryDocValues binary, NumericDocValues counts, BytesRef targetKey) {
        return new KeyFilteredSortingArrayOrderBinaryDocValues(binary, counts, BytesRef.deepCopyOf(Objects.requireNonNull(targetKey)));
    }

    /**
     * Removes consecutive equal values from the sorted {@code values[0..count-1]} range. Uses swaps rather than
     * overwrites to keep every {@link org.apache.lucene.util.BytesRefBuilder} reachable in the array for reuse on
     * future documents.
     */
    private void dedup() {
        if (count <= 1) {
            return;
        }
        int deduped = 1;
        for (int i = 1; i < count; i++) {
            if (values[i].get().bytesEquals(values[deduped - 1].get()) == false) {
                ArrayUtil.swap(values, i, deduped);
                deduped++;
            }
        }
        count = deduped;
    }

    @Override
    public boolean advanceExact(int doc) throws IOException {
        count = 0;

        if (counts == null || counts.advanceExact(doc) == false) {
            return false;
        }

        int slotCount = Math.toIntExact(counts.longValue());

        if (binary.advanceExact(doc) == false) {
            return false;
        }

        BytesRef bytes = binary.binaryValue();

        in.reset(bytes.bytes, bytes.offset, bytes.length);
        int matching = 0;
        for (int i = 0; i < slotCount; i++) {
            int prefix = in.readVInt();
            int slotKeyStart = in.getPosition();  // absolute position of key bytes in bytes.bytes
            if (prefix == 0) {
                // Null slot: [0]key\0 — skip past key bytes and separator.
                int keyLen = ESVectorUtil.indexOf(bytes.bytes, slotKeyStart, bytes.length - (slotKeyStart - bytes.offset), (byte) 0);
                assert keyLen != -1 : "KeyedArrayOrderInlineNull null slot has no separator byte";
                in.skipBytes(keyLen + 1);
            } else {
                // Non-null slot: [valueLen+1]key\0value — valueLen = prefix - 1.
                int valueLen = prefix - 1;
                int keyLen = ESVectorUtil.indexOf(bytes.bytes, slotKeyStart, bytes.length - (slotKeyStart - bytes.offset), (byte) 0);
                assert keyLen != -1 : "KeyedArrayOrderInlineNull slot has no separator byte";
                in.skipBytes(keyLen + 1);
                if (matchesTargetKey(bytes.bytes, slotKeyStart, keyLen)) {
                    if (matching == values.length) {
                        growToFitRemainingSlots(bytes, matching, valueLen, slotCount - i - 1);
                    }
                    values[matching].copyBytes(bytes.bytes, in.getPosition(), valueLen);
                    matching++;
                }
                in.skipBytes(valueLen);
            }
        }
        count = matching;
        sort();
        dedup();
        return count > 0;
    }

    private boolean matchesTargetKey(byte[] bytes, int keyStart, int keyLen) {
        return targetKey == null
            || (keyLen == targetKey.length
                && Arrays.equals(
                    bytes,
                    keyStart,
                    keyStart + keyLen,
                    targetKey.bytes,
                    targetKey.offset,
                    targetKey.offset + targetKey.length
                ));
    }

    /**
     * Grows the scratch to hold the {@code retained} values already copied, the value at the stream position, and the retained values in
     * the {@code remainingSlots} slots after it. The stream position is the same on return.
     *
     * @param valueLen length in bytes of the value at the stream position
     */
    private void growToFitRemainingSlots(BytesRef bytes, int retained, int valueLen, int remainingSlots) throws IOException {
        int valuePosition = in.getPosition();
        in.skipBytes(valueLen);
        count = retained + 1 + countRemainingMatches(bytes, remainingSlots);
        grow();
        in.setPosition(valuePosition);
    }

    /**
     * Counts the retained values in the next {@code remainingSlots} slots, starting at the stream position. Leaves the stream after
     * those slots.
     */
    private int countRemainingMatches(BytesRef bytes, int remainingSlots) throws IOException {
        int matches = 0;
        for (int i = 0; i < remainingSlots; i++) {
            int prefix = in.readVInt();
            int slotKeyStart = in.getPosition();
            int keyLen = ESVectorUtil.indexOf(bytes.bytes, slotKeyStart, bytes.length - (slotKeyStart - bytes.offset), (byte) 0);
            assert keyLen != -1 : "KeyedArrayOrderInlineNull slot has no separator byte";
            in.skipBytes(keyLen + 1);
            if (prefix != 0) {
                if (matchesTargetKey(bytes.bytes, slotKeyStart, keyLen)) {
                    matches++;
                }
                in.skipBytes(prefix - 1);
            }
        }
        return matches;
    }
}
