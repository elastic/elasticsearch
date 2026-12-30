/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest.attachment;

import org.elasticsearch.common.breaker.CircuitBreakingException;

import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * Collects Tika's extracted text in fixed-size chunks, so the full text only exists once, as the final {@link String}.
 * <p>
 * Tika's {@code parseToString} grows a {@code StringWriter} (up to 3x the text), copies it into a {@code String}, and the processor copied
 * it again to {@code trim()} it. Here each full chunk becomes a {@code String} (Latin-1 where possible), and {@link #toTrimmedString()}
 * joins them with a single allocation. Not thread safe.
 * <p>
 * Each chunk's bytes are passed to a charge hook before the chunk is allocated. If the hook trips a circuit breaker, the writer drops its
 * chunks and fails every later write with the same exception, because Tika's parsers sometimes swallow exceptions from the handler;
 * {@link #ensureNotTripped()} surfaces the trip once parsing is done.
 */
final class ChunkedTextWriter extends Writer {

    static final int DEFAULT_CHUNK_SIZE = 8192;
    // small attachments shouldn't pay for a full chunk
    static final int INITIAL_BUFFER_SIZE = 256;

    private final int chunkSize;
    private final LongConsumer chargeChunk;
    private char[] buffer;
    private int bufferLength;
    private List<String> chunks = new ArrayList<>();
    private long length;
    private long chunkBytes;
    private boolean allLatin1 = true;
    private CircuitBreakingException tripped;

    ChunkedTextWriter(int chunkSize) {
        this(chunkSize, bytes -> {});
    }

    /**
     * @param chargeChunk called with the bytes of each chunk before it is allocated; may throw {@link CircuitBreakingException}
     */
    ChunkedTextWriter(int chunkSize, LongConsumer chargeChunk) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunk size must be positive but was [" + chunkSize + "]");
        }
        this.chunkSize = chunkSize;
        this.buffer = new char[Math.min(INITIAL_BUFFER_SIZE, chunkSize)];
        this.chargeChunk = chargeChunk;
    }

    @Override
    public void write(char[] cbuf, int off, int len) {
        ensureOpen();
        Objects.checkFromIndexSize(off, len, cbuf.length);
        while (len > 0) {
            int n = Math.min(len, ensureRoom());
            System.arraycopy(cbuf, off, buffer, bufferLength, n);
            append(n);
            off += n;
            len -= n;
        }
    }

    @Override
    public void write(String str, int off, int len) {
        ensureOpen();
        Objects.checkFromIndexSize(off, len, str.length());
        while (len > 0) {
            int n = Math.min(len, ensureRoom());
            str.getChars(off, off + n, buffer, bufferLength);
            append(n);
            off += n;
            len -= n;
        }
    }

    @Override
    public void write(int c) {
        ensureOpen();
        ensureRoom();
        buffer[bufferLength] = (char) c;
        append(1);
    }

    /** Makes room for at least one char, growing the buffer (up to the chunk size) if it is full, and returns the free space. */
    private int ensureRoom() {
        if (bufferLength == buffer.length) {
            assert buffer.length < chunkSize : "a full chunk is sealed right away";
            buffer = Arrays.copyOf(buffer, Math.min(chunkSize, buffer.length * 2));
        }
        return buffer.length - bufferLength;
    }

    private void append(int n) {
        bufferLength += n;
        length += n;
        if (bufferLength == chunkSize) {
            sealBuffer();
        }
    }

    private void sealBuffer() {
        if (bufferLength > 0) {
            boolean latin1 = isLatin1(buffer, bufferLength);
            long bytes = latin1 ? bufferLength : 2L * bufferLength;
            try {
                chargeChunk.accept(bytes);
            } catch (CircuitBreakingException e) {
                tripped = e;
                chunks = null;
                throw e;
            }
            chunks.add(new String(buffer, 0, bufferLength));
            chunkBytes += bytes;
            allLatin1 &= latin1;
            bufferLength = 0;
        }
    }

    private static boolean isLatin1(char[] chars, int length) {
        for (int i = 0; i < length; i++) {
            if (chars[i] > 0xFF) {
                return false;
            }
        }
        return true;
    }

    /** Number of chars written so far, untrimmed. */
    long length() {
        return length;
    }

    /** Bytes held by the chunks, as passed to the charge hook. Includes chars still buffered, which are sealed into a chunk first. */
    long chunkBytes() {
        ensureOpen();
        sealBuffer();
        return chunkBytes;
    }

    /** An upper bound of the bytes {@link #toTrimmedString()} allocates for its result. */
    long trimmedStringBytes() {
        ensureOpen();
        sealBuffer();
        return allLatin1 ? length : 2L * length;
    }

    /** Throws the {@link CircuitBreakingException} the charge hook threw, if any, even if Tika swallowed it. */
    void ensureNotTripped() {
        if (tripped != null) {
            throw tripped;
        }
    }

    /**
     * Writes the chars to {@code out}, chunk by chunk, without copying the whole text.
     */
    void writeTo(Writer out) throws IOException {
        ensureOpen();
        sealBuffer();
        // the sealed buffer is empty, reuse it to pass on each chunk
        for (String chunk : chunks) {
            for (int off = 0; off < chunk.length(); off += buffer.length) {
                int n = Math.min(buffer.length, chunk.length() - off);
                chunk.getChars(off, off + n, buffer, 0);
                out.write(buffer, 0, n);
            }
        }
    }

    /**
     * Returns the text trimmed exactly like {@link String#trim()} and releases the chunks. The writer can't be used afterwards.
     */
    String toTrimmedString() {
        ensureOpen();
        sealBuffer();
        final List<String> chunks = this.chunks;
        this.chunks = null;

        int first = 0;
        int start = -1;
        for (; first < chunks.size(); first++) {
            start = firstNonWhitespace(chunks.get(first));
            if (start >= 0) {
                break;
            }
        }
        if (start < 0) {
            return "";
        }
        int last = chunks.size() - 1;
        int end = -1;
        for (; last >= first; last--) {
            end = lastNonWhitespace(chunks.get(last));
            if (end >= 0) {
                break;
            }
        }
        assert end >= 0 : "chunk [" + first + "] has a non-whitespace char";
        end++; // exclusive

        if (first == last) {
            return chunks.get(first).substring(start, end);
        }
        String[] parts = new String[last - first + 1];
        parts[0] = chunks.get(first).substring(start);
        for (int i = first + 1; i < last; i++) {
            parts[i - first] = chunks.get(i);
        }
        parts[parts.length - 1] = chunks.get(last).substring(0, end);
        // String#join allocates the result once, without an intermediate copy
        return String.join("", parts);
    }

    /** Index of the first char that {@link String#trim()} keeps, or -1 if it would drop all of them. */
    private static int firstNonWhitespace(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) > ' ') {
                return i;
            }
        }
        return -1;
    }

    /** Index of the last char that {@link String#trim()} keeps, or -1 if it would drop all of them. */
    private static int lastNonWhitespace(String s) {
        for (int i = s.length() - 1; i >= 0; i--) {
            if (s.charAt(i) > ' ') {
                return i;
            }
        }
        return -1;
    }

    private void ensureOpen() {
        ensureNotTripped();
        if (chunks == null) {
            throw new IllegalStateException("text was already collected");
        }
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
}
