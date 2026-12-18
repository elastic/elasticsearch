/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

public class ChunkBoundsTests extends ESTestCase {

    public void testValuesThatFitAreKeptWhole() {
        final ChunkBounds bounds = ChunkBounds.of(new BytesRef("apple"), new BytesRef("banana"), 64);
        assertThat(new BytesRef(bounds.lower()).utf8ToString(), equalTo("apple"));
        assertThat(new BytesRef(bounds.upper()).utf8ToString(), equalTo("banana"));
    }

    public void testALongUpperBoundIsCutAndItsLastByteRaised() {
        final ChunkBounds bounds = ChunkBounds.of(new BytesRef("a"), new BytesRef("azzzzzzzzz"), 3);
        assertThat(new BytesRef(bounds.lower()).utf8ToString(), equalTo("a"));
        assertThat(new BytesRef(bounds.upper()).utf8ToString(), equalTo("azz{"));
    }

    public void testTrailingOnesAreDroppedBeforeTheLastByteIsRaised() {
        final BytesRef min = new BytesRef(new byte[] { 1, 2, 3 });
        final BytesRef max = new BytesRef(new byte[] { 1, 2, 3, (byte) 0xFF, (byte) 0xFF, 9 });
        final ChunkBounds bounds = ChunkBounds.of(min, max, 2);
        assertArrayEquals(new byte[] { 1, 2, 4 }, bounds.upper());
    }

    public void testAnUpperBoundThatCannotBeRoundedUpIsOpen() {
        final byte[] ones = new byte[10];
        Arrays.fill(ones, (byte) 0xFF);
        final ChunkBounds bounds = ChunkBounds.of(new BytesRef(new byte[] { 0 }), new BytesRef(ones), 3);
        assertThat(bounds.upper(), nullValue());
        assertThat(bounds.lower().length, equalTo(1));
    }

    public void testWhatTheTwoValuesShareIsCappedBeforeTheBoundBytesAreAdded() {
        final byte[] shared = new byte[ChunkRangeSkip.MAX_SHARED_BYTES + 100];
        Arrays.fill(shared, (byte) 'x');
        final BytesRef min = withSuffix(shared, 'a');
        final BytesRef max = withSuffix(shared, 'b');
        final int boundBytes = between(1, 64);
        final ChunkBounds bounds = ChunkBounds.of(min, max, boundBytes);
        assertThat(bounds.lower().length, equalTo(ChunkRangeSkip.MAX_SHARED_BYTES + boundBytes));
    }

    public void testBoundsHoldEveryValueBetweenTheTwoThatWereCut() {
        for (int iteration = 0; iteration < 200; iteration++) {
            final BytesRef first = randomBytes();
            final BytesRef second = randomBytes();
            final BytesRef min = first.compareTo(second) <= 0 ? first : second;
            final BytesRef max = min == first ? second : first;
            final int boundBytes = between(ChunkRangeOptions.MIN_BOUND_BYTES, ChunkRangeOptions.MAX_BOUND_BYTES);

            final ChunkBounds bounds = ChunkBounds.of(min, max, boundBytes);

            assertThat(compare(bounds.lower(), min), lessThanOrEqualTo(0));
            assertTrue("the lower bound is a prefix of the smallest value", startsWith(min, bounds.lower()));
            assertThat(bounds.lower().length, lessThanOrEqualTo(ChunkRangeSkip.MAX_SHARED_BYTES + boundBytes));
            if (bounds.upper() != null) {
                assertThat(compare(bounds.upper(), max), greaterThanOrEqualTo(0));
                assertThat(bounds.upper().length, lessThanOrEqualTo(ChunkRangeSkip.MAX_SHARED_BYTES + boundBytes));
            }
            final int mismatch = Arrays.mismatch(
                min.bytes,
                min.offset,
                min.offset + min.length,
                max.bytes,
                max.offset,
                max.offset + max.length
            );
            final int shared = mismatch < 0 ? min.length : mismatch;
            final int cutLength = Math.min(shared, ChunkRangeSkip.MAX_SHARED_BYTES) + boundBytes;
            assertThat(bounds.lower().length, equalTo(Math.min(min.length, cutLength)));
            if (max.length <= cutLength) {
                assertArrayEquals("a value that fits is kept as it is", copy(max), bounds.upper());
            }
        }
    }

    private static int compare(byte[] bound, BytesRef value) {
        return Arrays.compareUnsigned(bound, 0, bound.length, value.bytes, value.offset, value.offset + value.length);
    }

    private static boolean startsWith(BytesRef value, byte[] prefix) {
        return value.length >= prefix.length
            && Arrays.equals(value.bytes, value.offset, value.offset + prefix.length, prefix, 0, prefix.length);
    }

    private static byte[] copy(BytesRef value) {
        return Arrays.copyOfRange(value.bytes, value.offset, value.offset + value.length);
    }

    private static BytesRef withSuffix(byte[] shared, char suffix) {
        final byte[] bytes = Arrays.copyOf(shared, shared.length + 1);
        bytes[shared.length] = (byte) suffix;
        return new BytesRef(bytes);
    }

    private static BytesRef randomBytes() {
        final byte[] alphabet = { 0, 1, (byte) 0xFE, (byte) 0xFF };
        final byte[] bytes = new byte[between(0, 700)];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = rarely() ? randomByte() : alphabet[between(0, alphabet.length - 1)];
        }
        final int offset = between(0, 3);
        final byte[] padded = new byte[offset + bytes.length + between(0, 3)];
        System.arraycopy(bytes, 0, padded, offset, bytes.length);
        return new BytesRef(padded, offset, bytes.length);
    }
}
