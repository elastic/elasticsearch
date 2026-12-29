/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.PagedBytesReference;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.ByteArray;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class BytesReferenceCursorTests extends ESTestCase {

    /** Reads at random positions, mostly ascending as column cursors read, answer what the reference itself answers. */
    public void testReadsMatchReference() {
        final BytesReference ref = randomChunked(randomIntBetween(8, 500));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        int position = 0;
        for (int i = 0; i < 200; i++) {
            position = rarely() ? randomIntBetween(0, ref.length() - 8) : Math.min(position + randomIntBetween(0, 9), ref.length() - 8);
            switch (randomIntBetween(0, 3)) {
                case 0 -> assertThat(cursor.getIntLE(position), equalTo(ref.getIntLE(position)));
                case 1 -> assertThat(cursor.getLongLE(position), equalTo(ref.getLongLE(position)));
                case 2 -> {
                    final int count = randomIntBetween(0, ref.length() - position);
                    final BytesRef scratch = new BytesRef();
                    final BytesRef read = cursor.bytesRef(position, count, scratch, randomBoolean());
                    assertThat(read, sameInstance(scratch));
                    assertThat(read, equalTo(ref.slice(position, count).toBytesRef()));
                }
                case 3 -> {
                    final float[] floats = new float[randomIntBetween(0, (ref.length() - position) / Float.BYTES)];
                    cursor.readFloatsLE(position, floats);
                    for (int f = 0; f < floats.length; f++) {
                        final int bits = ref.getIntLE(position + f * Float.BYTES);
                        assertThat("float " + f, Float.floatToRawIntBits(floats[f]), equalTo(bits));
                    }
                }
                default -> throw new AssertionError();
            }
        }
    }

    /** The pages of a {@link PagedBytesReference}, whose iterator reuses the ref it returns, are each read from. */
    public void testPagedBytesReference() {
        final int length = PageCacheRecycler.BYTE_PAGE_SIZE * between(2, 3) + between(0, 100);
        final byte[] content = randomByteArrayOfLength(length);
        final ByteArray array = BigArrays.NON_RECYCLING_INSTANCE.newByteArray(length);
        array.set(0, content, 0, length);
        final BytesReference ref = BytesReference.fromByteArray(array, length);
        assertThat(ref, instanceOf(PagedBytesReference.class));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        for (int position = 0; position <= length - Long.BYTES; position += between(1, 1000)) {
            assertThat(cursor.getLongLE(position), equalTo(ByteUtils.readLongLE(content, position)));
        }
        final int spanning = PageCacheRecycler.BYTE_PAGE_SIZE - 3;
        assertThat(cursor.getLongLE(spanning), equalTo(ByteUtils.readLongLE(content, spanning)));
        assertThat(cursor.bytesRef(spanning, 6, new BytesRef(), randomBoolean()), equalTo(new BytesRef(content, spanning, 6)));
    }

    /** The bytes of a value that spans pages are a copy of their own, which later reads leave alone. */
    public void testHeldBytesStayValid() {
        final BytesReference ref = CompositeBytesReference.of(new BytesArray(new byte[] { 1, 2, 3 }), new BytesArray(new byte[] { 4, 5 }));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        final BytesRef scratch = new BytesRef();
        final BytesRef spanning = BytesRef.deepCopyOf(cursor.bytesRef(1, 3, scratch, true));
        final byte[] heldBytes = scratch.bytes;
        final int heldOffset = scratch.offset;
        assertThat(cursor.bytesRef(0, 5, scratch, randomBoolean()), equalTo(ref.toBytesRef()));
        assertThat(cursor.bytesRef(3, 2, scratch, randomBoolean()), equalTo(new BytesRef(new byte[] { 4, 5 })));
        assertThat(new BytesRef(heldBytes, heldOffset, 3), equalTo(spanning));
        assertThat(spanning, equalTo(new BytesRef(new byte[] { 2, 3, 4 })));
    }

    /** Without retaining, values that span pages share a buffer, which a copy of the cursor does not. */
    public void testSpanningBytesAreReusedWhenNotRetained() {
        final BytesReference ref = CompositeBytesReference.of(new BytesArray(new byte[] { 1, 2, 3 }), new BytesArray(new byte[] { 4, 5 }));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        final BytesRef first = cursor.bytesRef(0, 5, new BytesRef(), false);
        assertThat(first, equalTo(ref.toBytesRef()));
        final BytesReferenceCursor copy = cursor.copy();
        assertThat(copy.bytesRef(2, 2, new BytesRef(), false), equalTo(new BytesRef(new byte[] { 3, 4 })));
        assertThat("a copy leaves the buffer alone", first, equalTo(ref.toBytesRef()));
        final BytesRef retained = cursor.bytesRef(1, 3, new BytesRef(), true);
        assertThat("a retained value leaves the buffer alone", first, equalTo(ref.toBytesRef()));
        final BytesRef second = cursor.bytesRef(2, 2, new BytesRef(), false);
        assertThat(second, equalTo(new BytesRef(new byte[] { 3, 4 })));
        assertThat(second.bytes, sameInstance(first.bytes));
        assertThat(retained, equalTo(new BytesRef(new byte[] { 2, 3, 4 })));
    }

    /** A copy starts where its original is and moves on its own. */
    public void testCopyIsIndependent() {
        final BytesReference ref = randomChunked(randomIntBetween(64, 200));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        assertThat(cursor.getLongLE(16), equalTo(ref.getLongLE(16)));
        final BytesReferenceCursor copy = cursor.copy();
        final int end = ref.length() - 8;
        assertThat(copy.getLongLE(end), equalTo(ref.getLongLE(end)));
        assertThat(cursor.getLongLE(17), equalTo(ref.getLongLE(17)));
        assertThat(copy.getIntLE(0), equalTo(ref.getIntLE(0)));
    }

    public void testOutOfBounds() {
        final BytesReference ref = randomChunked(randomIntBetween(8, 64));
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        final int length = ref.length();
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.getIntLE(length - 3));
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.getLongLE(-1));
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.bytesRef(length - 1, 2, new BytesRef(), randomBoolean()));
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.bytesRef(0, -1, new BytesRef(), randomBoolean()));
        assertThat(cursor.bytesRef(length, 0, new BytesRef(), randomBoolean()).length, equalTo(0));
    }

    /** A reference backed by a single array is read straight from it. */
    public void testSingleArray() {
        final int offset = between(0, 4);
        final byte[] array = randomByteArrayOfLength(offset + between(8, 64));
        final BytesReference ref = new BytesArray(array, offset, array.length - offset);
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(ref).cursor();
        final int position = between(0, ref.length() - Long.BYTES);
        assertThat(cursor.getLongLE(position), equalTo(ref.getLongLE(position)));
        final BytesRef read = cursor.bytesRef(position, Long.BYTES, new BytesRef(), randomBoolean());
        assertThat(read.bytes, sameInstance(array));
        assertThat(read.offset, equalTo(offset + position));
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.bytesRef(0, -1, new BytesRef(), randomBoolean()));
    }

    public void testEmpty() {
        final BytesReferenceCursor cursor = BytesReferenceCursor.Pages.of(BytesArray.EMPTY).cursor();
        assertThat(cursor.bytesRef(0, 0, new BytesRef(), randomBoolean()).length, equalTo(0));
        expectThrows(IndexOutOfBoundsException.class, () -> cursor.getIntLE(0));
    }

    /** {@code length} random bytes in pages of random, sometimes empty, sizes, each at a random offset in its array. */
    private static BytesReference randomChunked(int length) {
        final List<BytesReference> pages = new ArrayList<>();
        int remaining = length;
        while (remaining > 0) {
            final int pageLength = Math.min(remaining, randomIntBetween(0, 16));
            final int offset = randomIntBetween(0, 4);
            final byte[] array = randomByteArrayOfLength(offset + pageLength + randomIntBetween(0, 4));
            pages.add(new BytesArray(array, offset, pageLength));
            remaining -= pageLength;
        }
        return pages.size() == 1 ? pages.get(0) : CompositeBytesReference.of(pages.toArray(new BytesReference[0]));
    }
}
