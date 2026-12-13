/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Finds logical CSV records and their field boundaries on the raw UTF-8 bytes, so a reader can decode only the
 * fields it needs. Record boundaries follow {@link CsvLogicalRecordReader#nextRecord} exactly: a quote opens a
 * quoted region only at the start of a field (after optional {@code ' '}, {@code '\t'}, {@code '\f'}), a doubled quote
 * stays inside it, an escape (when escape-aware) carries the byte after it, and an unquoted {@code \n}, {@code \r}
 * or {@code \r\n} ends the record. Every special byte is ASCII and no UTF-8 multi-byte sequence contains an ASCII
 * byte, so scanning bytes finds the same boundaries as scanning decoded chars, and the byte accounting is exact.
 *
 * <p>Each field is classified as {@link #SIMPLE} when nothing about it can make the tokenizer do more than read its
 * value: unquoted with no quote or escape byte, or quoted from its first byte to its last with no escape inside.
 * Everything else is {@link #COMPLEX}, and a caller that skips fields must hand complex ones to the tokenizer
 * verbatim, so their errors and decoding stay the tokenizer's.
 */
final class CsvByteRecordScanner {

    static final byte SIMPLE = 0;
    static final byte COMPLEX = 1;

    /** The buffer a read starts with; it doubles whenever one record fills it. */
    static final int DEFAULT_BUFFER_SIZE = 1 << 20;

    /**
     * Bytes the first fill asks the stream for. Each later fill asks for twice as many, up to the buffer size, so a read
     * that stops after a few records, as one under a LIMIT does, has not pulled a whole buffer from storage.
     */
    static final int FIRST_READ_SIZE = 1 << 13;

    private final InputStream in;
    private final byte quote;
    private final byte delim;
    private final byte esc;
    private final boolean quoteAware;
    private final boolean escapeAware;
    private final int maxRecordBytes;
    /** Bytes that stop the unquoted run scan: delimiter, quote, escape, CR, LF. */
    private final boolean[] unquotedStop = new boolean[256];

    private byte[] buf;
    private int pos;
    private int limit;
    private boolean eof;
    private int readAhead = FIRST_READ_SIZE;

    private long bytesRead;
    private int lastRecordBytes;

    private int recStart;
    private int recEnd;
    private int fieldCount;
    /**
     * Fields of one record whose bounds are recorded. A record with more is {@link #COMPLEX}, so the bounds arrays stay
     * small however many delimiters a record under the cap holds.
     */
    static final int MAX_TRACKED_FIELDS = 1 << 16;

    private int[] fieldStart = new int[128];
    private int[] fieldEnd = new int[128];
    private boolean hasComplexField;

    CsvByteRecordScanner(
        InputStream in,
        char quoteChar,
        char delimiter,
        char escapeChar,
        boolean quoteAware,
        boolean escapeAware,
        int maxRecordBytes,
        long initialBytesRead,
        int initialBufferSize
    ) {
        if (supports(quoteChar, delimiter, escapeChar, quoteAware, escapeAware) == false) {
            throw new IllegalArgumentException("byte scanning needs single-byte specials with one role each");
        }
        this.in = in;
        this.quote = (byte) quoteChar;
        this.delim = (byte) delimiter;
        this.esc = (byte) escapeChar;
        this.quoteAware = quoteAware;
        this.escapeAware = escapeAware;
        this.maxRecordBytes = maxRecordBytes;
        this.bytesRead = initialBytesRead;
        this.buf = new byte[initialBufferSize];
        unquotedStop[delimiter] = true;
        unquotedStop['\n'] = true;
        unquotedStop['\r'] = true;
        if (quoteAware) {
            unquotedStop[quoteChar] = true;
        }
        if (escapeAware) {
            unquotedStop[escapeChar] = true;
        }
    }

    /** Whether a dialect can be scanned on bytes: single-byte specials that each play one role. */
    static boolean supports(char quoteChar, char delimiter, char escapeChar, boolean quoteAware, boolean escapeAware) {
        if (delimiter > 0x7f || delimiter == '\n' || delimiter == '\r') {
            return false;
        }
        if (quoteAware && (quoteChar > 0x7f || quoteChar == delimiter || quoteChar == '\n' || quoteChar == '\r')) {
            return false;
        }
        if (escapeAware
            && (escapeChar > 0x7f || escapeChar == delimiter || escapeChar == quoteChar || escapeChar == '\n' || escapeChar == '\r')) {
            return false;
        }
        return true;
    }

    /**
     * Advances to the next logical record. Returns {@code false} at end of input. A record whose bytes, terminator
     * included, exceed the cap is skipped to its logical end and reported with {@link CsvRecordTooLargeException},
     * as {@link CsvLogicalRecordReader#nextRecord} does.
     */
    boolean nextRecord() throws IOException {
        while (true) {
            switch (scan()) {
                case SCAN_DONE:
                    return true;
                case SCAN_EOF:
                    return false;
                case SCAN_TOO_LARGE_CONSUMED:
                    throw new CsvRecordTooLargeException(maxRecordBytes);
                case SCAN_TOO_LARGE:
                    drainOversized();
                    throw new CsvRecordTooLargeException(maxRecordBytes);
                case SCAN_MORE:
                    // The record runs past the buffered bytes; make room and rescan it from its start.
                    if (fill() == false) {
                        eof = true;
                    }
                    break;
                default:
                    throw new AssertionError("unknown scan result");
            }
        }
    }

    private static final int SCAN_DONE = 0;
    private static final int SCAN_MORE = 1;
    private static final int SCAN_EOF = 2;
    private static final int SCAN_TOO_LARGE = 3;
    private static final int SCAN_TOO_LARGE_CONSUMED = 4;

    /** Scans one record from {@link #pos}. On {@link #SCAN_MORE} and {@link #SCAN_TOO_LARGE} nothing is consumed. */
    private int scan() {
        final byte[] b = buf;
        final int lim = limit;
        final int start = pos;
        if (start >= lim) {
            return eof ? SCAN_EOF : SCAN_MORE;
        }
        final boolean[] stop = unquotedStop;
        int i = start;
        int fc = 0;
        int fs = start;
        byte kind = SIMPLE;
        hasComplexField = false;
        // The record reader's "field has non-whitespace" flag, derived lazily: forced by an escape, otherwise any
        // non-whitespace byte from nwFrom (the field start, or just past a closed quoted region) on.
        int nwFrom = start;
        boolean nwForced = false;
        boolean closed = false;
        while (true) {
            int j = i;
            while (j < lim && stop[b[j] & 0xff] == false) {
                j++;
            }
            if (closed && j > i) {
                kind = COMPLEX; // content after a closing quote
            }
            if (j >= lim) {
                if (eof == false) {
                    return more(start, lim);
                }
                addField(fc, fs, lim, kind);
                return finish(start, lim, lim);
            }
            byte c = b[j];
            if (c == delim) {
                addField(fc++, fs, j, kind);
                i = j + 1;
                fs = i;
                kind = SIMPLE;
                nwFrom = i;
                nwForced = false;
                closed = false;
                continue;
            }
            if (c == '\n') {
                addField(fc, fs, j, kind);
                return finish(start, j, j + 1);
            }
            if (c == '\r') {
                if (j + 1 >= lim && eof == false) {
                    return more(start, lim);
                }
                addField(fc, fs, j, kind);
                return finish(start, j, (j + 1 < lim && b[j + 1] == '\n') ? j + 2 : j + 1);
            }
            if (escapeAware && c == esc) {
                kind = COMPLEX;
                nwForced = true;
                if (j + 1 >= lim) {
                    if (eof == false) {
                        return more(start, lim);
                    }
                    i = lim;
                    continue;
                }
                i = j + 2;
                continue;
            }
            // c is the quote char
            if (nwForced || hasNonWhitespace(b, nwFrom, j)) {
                kind = COMPLEX; // a literal quote inside unquoted content
                i = j + 1;
                continue;
            }
            if (j != fs || closed) {
                kind = COMPLEX;
            }
            int k = j + 1;
            while (true) {
                while (k < lim && b[k] != quote && (escapeAware == false || b[k] != esc)) {
                    k++;
                }
                if (k >= lim) {
                    if (eof == false) {
                        return more(start, lim);
                    }
                    addField(fc, fs, lim, COMPLEX); // unterminated quoted field: the tokenizer reports it
                    return finish(start, lim, lim);
                }
                if (b[k] == quote) {
                    if (k + 1 >= lim && eof == false) {
                        return more(start, lim);
                    }
                    if (k + 1 < lim && b[k + 1] == quote) {
                        k += 2;
                        continue;
                    }
                    k++;
                    break;
                }
                kind = COMPLEX; // an escape inside the quoted region carries the next byte
                if (k + 1 >= lim) {
                    if (eof == false) {
                        return more(start, lim);
                    }
                    k = lim;
                    continue;
                }
                k += 2;
            }
            closed = true;
            i = k;
            nwFrom = k;
        }
    }

    private static boolean hasNonWhitespace(byte[] b, int from, int to) {
        for (int k = from; k < to; k++) {
            byte c = b[k];
            if (c != ' ' && c != '\t' && c != '\f') {
                return true;
            }
        }
        return false;
    }

    private int more(int start, int lim) {
        return lim - start > maxRecordBytes ? SCAN_TOO_LARGE : SCAN_MORE;
    }

    private void addField(int k, int s, int e, byte kind) {
        if (k >= MAX_TRACKED_FIELDS) {
            // Only the record cap bounds how many fields a record has. Stop recording them and hand the record over whole.
            hasComplexField = true;
            return;
        }
        if (k == fieldStart.length) {
            int n = k * 2;
            fieldStart = Arrays.copyOf(fieldStart, n);
            fieldEnd = Arrays.copyOf(fieldEnd, n);
        }
        fieldStart[k] = s;
        fieldEnd[k] = e;
        fieldCount = k + 1;
        if (kind == COMPLEX) {
            hasComplexField = true;
        }
    }

    private int finish(int start, int contentEnd, int next) {
        int recordBytes = next - start;
        pos = next;
        bytesRead += recordBytes;
        lastRecordBytes = recordBytes;
        if (recordBytes > maxRecordBytes) {
            return SCAN_TOO_LARGE_CONSUMED;
        }
        recStart = start;
        recEnd = contentEnd;
        return SCAN_DONE;
    }

    /** Skips an oversized record from {@link #pos} to its logical end by the same state machine, without keeping it. */
    private void drainOversized() throws IOException {
        boolean inQuotes = false;
        boolean nonWs = false;
        long counted = 0;
        while (true) {
            int c = nextDrainByte();
            if (c < 0) {
                break;
            }
            counted++;
            if (escapeAware && c == esc) {
                if (nextDrainByte() >= 0) {
                    counted++;
                }
                if (inQuotes == false) {
                    nonWs = true;
                }
                continue;
            }
            if (inQuotes) {
                if (c == quote) {
                    int n = peekDrainByte();
                    if (n == quote) {
                        pos++;
                        counted++;
                    } else {
                        inQuotes = false;
                    }
                }
                continue;
            }
            if (c == '\n') {
                break;
            }
            if (c == '\r') {
                if (peekDrainByte() == '\n') {
                    pos++;
                    counted++;
                }
                break;
            }
            if (c == delim) {
                nonWs = false;
            } else if (quoteAware && c == quote && nonWs == false) {
                inQuotes = true;
            } else if (c != ' ' && c != '\t' && c != '\f') {
                nonWs = true;
            }
        }
        bytesRead += counted;
        lastRecordBytes = (int) Math.min(Integer.MAX_VALUE, counted);
    }

    private int nextDrainByte() throws IOException {
        if (pos >= limit && refillDiscarding() == false) {
            return -1;
        }
        return buf[pos++] & 0xff;
    }

    private int peekDrainByte() throws IOException {
        if (pos >= limit && refillDiscarding() == false) {
            return -1;
        }
        return buf[pos] & 0xff;
    }

    /** Reads at least one byte or returns -1 at the end; a stream that returns none is broken, not finished. */
    private int readSome(int off, int len) throws IOException {
        int n = in.read(buf, off, len);
        if (n == 0) {
            throw new IOException("Underlying input stream returned zero bytes");
        }
        return n;
    }

    /** Drops every buffered byte (all consumed) and reads more; used only while draining an oversized record. */
    private boolean refillDiscarding() throws IOException {
        pos = 0;
        limit = 0;
        if (eof) {
            return false;
        }
        int n = readSome(0, buf.length);
        if (n < 0) {
            eof = true;
            return false;
        }
        limit = n;
        return true;
    }

    /** Compacts the unconsumed bytes to the front, grows the buffer if one record fills it, and reads more. */
    private boolean fill() throws IOException {
        int remaining = limit - pos;
        if (pos > 0) {
            System.arraycopy(buf, pos, buf, 0, remaining);
            pos = 0;
            limit = remaining;
        }
        if (limit == buf.length) {
            buf = Arrays.copyOf(buf, buf.length * 2);
        }
        // The caller rescans the record from its start, so read until the buffered bytes have doubled: a long record
        // arriving in small reads is then scanned a bounded number of times in total, not once per read.
        final int target = Math.min(buf.length, Math.max(1, 2 * remaining));
        boolean read = false;
        while (limit < target) {
            int n = readSome(limit, Math.min(buf.length - limit, readAhead));
            if (n < 0) {
                break;
            }
            limit += n;
            read = true;
        }
        readAhead = (int) Math.min(buf.length, 2L * readAhead);
        return read;
    }

    byte[] buffer() {
        return buf;
    }

    int recordStart() {
        return recStart;
    }

    int recordEnd() {
        return recEnd;
    }

    int fieldCount() {
        return fieldCount;
    }

    int fieldStart(int k) {
        return fieldStart[k];
    }

    int fieldEnd(int k) {
        return fieldEnd[k];
    }

    /**
     * Whether any field of the current record is {@link #COMPLEX}. The field boundaries of such a record are this
     * scanner's reading of it, which the tokenizer need not share (it opens a quote after any control character, this
     * scanner only after a space, tab or form feed), so a caller must hand the tokenizer the whole record verbatim.
     */
    boolean hasComplexField() {
        return hasComplexField;
    }

    long bytesRead() {
        return bytesRead;
    }

    int lastRecordBytes() {
        return lastRecordBytes;
    }

    /** The current record as text, for cold error paths. */
    String recordText() {
        return new String(buf, recStart, recEnd - recStart, StandardCharsets.UTF_8);
    }
}
