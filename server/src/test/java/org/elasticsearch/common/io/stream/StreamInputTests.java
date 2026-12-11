/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.io.stream;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;
import org.mockito.Mockito;

import java.io.EOFException;
import java.io.IOException;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

// Note: read* methods are tested for concrete implementations, this just covers helpers to read strings
public class StreamInputTests extends ESTestCase {

    private StreamInput in = Mockito.spy(StreamInput.class);

    {
        try {
            Mockito.when(in.skip(anyLong())).thenAnswer(a -> a.getArguments()[0]);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    byte[] bytes = "0123456789".getBytes(UTF_8);

    public void testCalculateByteLengthOfAscii() throws IOException {
        // not enough bytes to read all chars
        assertNull(in.tryReadStringFromBytes(bytes, 1, 10, 10));
        assertNull(in.tryReadStringFromBytes(bytes, 0, 9, 10));
        verify(in, never()).skip(anyLong());

        assertThat(in.tryReadStringFromBytes(bytes, 9, 10, 1), is("9"));
        verify(in).skip(1);
        clearInvocations(in);

        assertThat(in.tryReadStringFromBytes(bytes, 0, 10, 10), is("0123456789"));
        verify(in).skip(10);
    }

    public void testCalculateByteLengthOfNonAscii() throws IOException {
        // copy a two bytes char into bytes
        System.arraycopy("©".getBytes(UTF_8), 0, bytes, 0, 2);

        assertNull(in.tryReadStringFromBytes(bytes, 0, 1, 1));
        verify(in, never()).skip(anyLong());

        assertThat(in.tryReadStringFromBytes(bytes, 0, 2, 1), is("©"));
        verify(in).skip(2);
        clearInvocations(in);

        assertThat(in.tryReadStringFromBytes(bytes, 0, 10, 9), is("©23456789"));
        verify(in).skip(10);
        clearInvocations(in);

        // copy a three bytes char into bytes
        System.arraycopy("€".getBytes(UTF_8), 0, bytes, 0, 3);

        assertNull(in.tryReadStringFromBytes(bytes, 0, 2, 1));
        verify(in, never()).skip(anyLong());

        assertThat(in.tryReadStringFromBytes(bytes, 0, 3, 1), is("€"));
        verify(in).skip(3);
        clearInvocations(in);

        assertThat(in.tryReadStringFromBytes(bytes, 0, 10, 8), is("€3456789"));
        verify(in).skip(10);
        clearInvocations(in);

        // not enough bytes to read all chars
        assertNull(in.tryReadStringFromBytes(bytes, 0, 10, 9));
        verify(in, never()).skip(anyLong());
    }

    public void testReadNonAsciiStringBeforeAnotherField() throws IOException {
        try (var out = new BytesStreamOutput()) {
            out.writeString("a©€");
            out.writeInt(42);
            final byte[] data = BytesReference.toBytes(out.bytes());
            try (var input = new ByteArrayStreamInput(data)) {
                final int charCount = input.readVInt();
                assertEquals("a©€", input.tryReadStringFromBytes(data, input.getPosition(), data.length, charCount));
                assertEquals(42, input.readInt());
                assertEquals(0, input.available());
            }
        }
    }

    public void testReadStringsAroundPageBoundary() throws IOException {
        final int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        final char highSurrogate = (char) between(Character.MIN_HIGH_SURROGATE, Character.MAX_HIGH_SURROGATE);
        final char lowSurrogate = (char) between(Character.MIN_LOW_SURROGATE, Character.MAX_LOW_SURROGATE);
        try (var out = new BytesStreamOutput(pageSize * 2)) {
            for (String value : List.of(
                "",
                "ascii",
                "©",
                "€",
                "a©€b",
                "\uD800",
                "\uDBFF",
                "\uDC00",
                "\uDFFF",
                String.valueOf(highSurrogate),
                String.valueOf(lowSurrogate),
                new String(new char[] { highSurrogate, lowSurrogate }),
                new String(new char[] { lowSurrogate, highSurrogate }),
                "a💩b",
                "€\uDC00©",
                "a".repeat(127) + "€", // 128 code units require a two-byte length prefix
                randomUnicodeOfLengthBetween(0, 200)
            )) {
                out.seek(0);
                out.writeString(value);
                final int stringSize = out.size();
                for (int offset = pageSize - stringSize - Integer.BYTES - 1; offset <= pageSize + 1; offset++) {
                    out.seek(offset);
                    out.writeString(value);
                    out.writeInt(42);

                    final var data = out.bytes();
                    try (var input = data.streamInput()) {
                        assertEquals(offset, input.skip(offset));
                        assertEquals(value, input.readString());
                        assertEquals(42, input.readInt());
                        assertEquals(0, input.available());
                    }
                }
            }
        }
    }

    public void testCalculateByteLengthOfIncompleteNonAscii() throws IOException {
        // copy first byte to the end of bytes, this way the string can't ever be read completely
        System.arraycopy("©".getBytes(UTF_8), 0, bytes, 9, 1);

        assertThat(in.tryReadStringFromBytes(bytes, 8, 10, 1), is("8"));
        verify(in).skip(1);
        clearInvocations(in);

        assertNull(in.tryReadStringFromBytes(bytes, 9, 10, 1));
        verify(in, never()).skip(anyLong());

        // copy first two bytes of a three bytes char into bytes (similar to above)
        System.arraycopy("€".getBytes(UTF_8), 0, bytes, 8, 2);

        assertThat(in.tryReadStringFromBytes(bytes, 7, 10, 1), is("7"));
        verify(in).skip(1);
        clearInvocations(in);

        assertNull(in.tryReadStringFromBytes(bytes, 8, 10, 1));
        verify(in, never()).skip(anyLong());
    }

    public void testCalculateByteLengthOfSurrogate() throws IOException {
        BytesStreamOutput bytesOut = new BytesStreamOutput();
        bytesOut.writeString("ab💩");
        bytes = bytesOut.bytes.array();

        assertThat(bytes[0], is((byte) 4)); // 2+2 characters
        assertThat(in.tryReadStringFromBytes(bytes, 1, bytes.length, 2), is("ab"));
        verify(in).skip(2);
        clearInvocations(in);

        // surrogates use a special encoding, their byte length differs to what new String expects
        assertNull(in.tryReadStringFromBytes(bytes, 1, bytes.length, 4));
        assertNull(in.tryReadStringFromBytes(bytes, 3, bytes.length, 2));
        assertNull(in.tryReadStringFromBytes(bytes, 3, bytes.length, 1));
        verify(in, never()).skip(anyLong());

        // set limit so tight that we cannot read the first 3 byte char
        assertNull(in.tryReadStringFromBytes(bytes, 3, 5, 1));
        verify(in, never()).skip(anyLong());

        // if using the UTF-8 encoding, the surrogate pair is encoded as 4 bytes (rather than 2x 3 bytes)
        // this form of encoding isn't supported
        System.arraycopy("💩".getBytes(UTF_8), 0, bytes, 0, 4);
        assertThrows(IOException.class, () -> in.tryReadStringFromBytes(bytes, 0, bytes.length, 2));
        verify(in, never()).skip(anyLong());
    }

    public void testReadImmutableMapsRejectOversizedDeclaration() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVInt(1_000_000_000);
            var payload = out.bytes();
            try (var in = payload.streamInput()) {
                expectThrows(EOFException.class, () -> in.readImmutableMap(StreamInput::readString, StreamInput::readString));
            }
            try (var in = payload.streamInput()) {
                expectThrows(EOFException.class, () -> in.readImmutableOpenMap(StreamInput::readString, StreamInput::readString));
            }
        }
    }
}
