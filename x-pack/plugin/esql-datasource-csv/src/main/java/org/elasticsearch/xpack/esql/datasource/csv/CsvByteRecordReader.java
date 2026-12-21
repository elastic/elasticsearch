/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;

import java.nio.charset.StandardCharsets;

/**
 * Zero-copy, UTF-8 {@code byte[]} sibling of {@link CsvLogicalRecordReader} for record-aligned
 * in-memory chunks that have already passed whole-chunk UTF-8 validation. Each logical record is
 * exposed in place as {@code buffer()[recordStart(), recordEnd())}, eliminating intermediate
 * {@code char[]} decoding, {@code BufferedReader} copying, and per-character UTF-8 width counting.
 *
 * <p>All whitespace tests mask bytes with {@code 0xFF} so negative signed non-ASCII UTF-8 bytes are
 * never mistaken for ASCII control whitespace. All delimiter, quote, and escape characters must be
 * ASCII ({@code < 0x80}); callers verify eligibility via {@link #isEligible(CsvFormatOptions)}.
 */
final class CsvByteRecordReader {

    private final byte[] buf;
    private int pos;
    private final int limit;
    private final byte quoteByte;
    private final byte delimByte;
    private final byte escapeByte;
    private final long quoteB;
    private final long delimB;
    private final long escB;
    private final int maxRecordBytes;
    private final boolean quoteAware;
    private final boolean escapeAware;
    private boolean failOnLineSpan;

    private int recStart;
    private int recEnd;
    private int lastRecordBytes;
    private boolean lastRecordTerminated = true;
    private long bytesRead;
    private int unquotedDelims;
    private boolean structurallySimple;

    CsvByteRecordReader(
        byte[] buf,
        int offset,
        int limit,
        char quoteChar,
        char delimiter,
        char escapeChar,
        int maxRecordBytes,
        boolean quoteAware,
        boolean escapeAware
    ) {
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("maxRecordBytes must be positive, got: " + maxRecordBytes);
        }
        assert quoteAware == false || (quoteChar != '\n' && quoteChar != '\r') : "quoteChar must not be a line terminator";
        this.buf = buf;
        this.pos = offset;
        this.limit = limit;
        this.quoteByte = (byte) quoteChar;
        this.delimByte = (byte) delimiter;
        this.escapeByte = (byte) escapeChar;
        this.quoteB = CsvSwar.broadcast(this.quoteByte);
        this.delimB = CsvSwar.broadcast(this.delimByte);
        this.escB = CsvSwar.broadcast(this.escapeByte);
        this.maxRecordBytes = maxRecordBytes;
        this.quoteAware = quoteAware;
        this.escapeAware = escapeAware;
    }

    /**
     * Returns {@code true} iff {@code options} use UTF-8, single-byte ASCII structural
     * characters, and a losslessly UTF-8-encodable {@code null_value} (no unpaired UTF-16
     * surrogates) so scanning and null matching can run directly on validated UTF-8 bytes.
     */
    static boolean isEligible(CsvFormatOptions options) {
        if (StandardCharsets.UTF_8.equals(options.encoding()) == false) {
            return false;
        }
        if (options.delimiter() >= 0x80) {
            return false;
        }
        if (options.quoting() && options.quoteChar() >= 0x80) {
            return false;
        }
        if (options.escaping() && options.escapeChar() >= 0x80) {
            return false;
        }
        String comment = options.commentPrefix();
        for (int i = 0; i < comment.length(); i++) {
            if (comment.charAt(i) >= 0x80) {
                return false;
            }
        }
        String nullValue = options.nullValue();
        if (nullValue != null && isLosslesslyUtf8Encodable(nullValue) == false) {
            return false;
        }
        return true;
    }

    private static boolean isLosslesslyUtf8Encodable(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isSurrogate(c)) {
                if (Character.isHighSurrogate(c) == false || i + 1 >= s.length() || Character.isLowSurrogate(s.charAt(i + 1)) == false) {
                    return false;
                }
                i++;
            }
        }
        return true;
    }

    CsvByteRecordReader failOnLineSpan() {
        this.failOnLineSpan = true;
        return this;
    }

    void setInitialByteOffset(long offset) {
        assert bytesRead == 0L : "initial offset must be set before any records are read";
        bytesRead = offset;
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

    int lastRecordBytes() {
        return lastRecordBytes;
    }

    boolean lastRecordTerminated() {
        return lastRecordTerminated;
    }

    long bytesRead() {
        return bytesRead;
    }

    /** Number of fields ({@code unquotedDelims + 1}) observed by the most recent {@link #nextRecord()}. */
    int fieldCount() {
        return unquotedDelims + 1;
    }

    /**
     * Whether the most recent {@link #nextRecord()} record is free of escapes, unclosed quotes,
     * quotes after content, content/quote after a closing quote, and non-standard ASCII control
     * whitespace.
     */
    boolean isStructurallySimple() {
        return structurallySimple;
    }

    private void failIfLineBreak(byte b) {
        if (failOnLineSpan && (b == '\n' || b == '\r')) {
            throw ExternalFailures.rowError(
                new CsvLogicalRecordReader.LineSpanningRecordException(),
                "A quoted field or an escaped line break spans several lines, "
                    + "but [multiline_fields] is not [true], so files are read and split on the assumption that no value does. Set "
                    + "[multiline_fields] to [true] to read such values"
            );
        }
    }

    /**
     * Scans the next logical record in place without copying bytes.
     *
     * @return {@code true} if a record is exposed in {@code [recordStart(), recordEnd())},
     *         {@code false} at end of chunk
     * @throws CsvRecordTooLargeException if the record exceeds {@code maxRecordBytes}
     */
    boolean nextRecord() throws CsvRecordTooLargeException {
        final byte[] data = buf;
        final int end = limit;
        int i = pos;
        if (i >= end) {
            return false;
        }
        final int start = i;
        final byte quote = quoteByte;
        final byte delim = delimByte;
        final byte esc = escapeByte;
        final long qB = quoteB;
        final long dB = delimB;
        final long eB = escB;
        final boolean qa = quoteAware;
        final boolean ea = escapeAware;
        final int cap = maxRecordBytes;
        final int hardEnd = (cap >= end - start) ? end : start + cap;

        boolean inQuotes = false;
        boolean fieldHasNonWhitespace = false;
        boolean fieldClosedQuote = false;
        int delims = 0;
        boolean simple = true;

        while (i < end) {
            if (i <= hardEnd - Long.BYTES) {
                if (inQuotes) {
                    int n = CsvSwar.skipQuoted(data, i, hardEnd, qB, eB);
                    if (n != i) {
                        i = n;
                        continue;
                    }
                } else if (fieldClosedQuote == false) {
                    long r = CsvSwar.skipPlain(data, i, hardEnd, dB, qB, eB);
                    int n = (int) r;
                    if (n != i) {
                        delims += (int) (r >>> 32);
                        fieldHasNonWhitespace = data[n - 1] != delim;
                        i = n;
                        continue;
                    }
                }
            }
            byte b = data[i];
            if (inQuotes) {
                failIfLineBreak(b);
            }
            int count = i - start + 1;
            if (count > cap) {
                throw overCap(i, start, inQuotes, fieldHasNonWhitespace, false);
            }
            if (inQuotes) {
                if (ea && b == esc) {
                    simple = false;
                    i++;
                    if (i < end) {
                        byte next = data[i];
                        failIfLineBreak(next);
                        if (i - start + 1 > cap) {
                            throw overCap(i, start, true, fieldHasNonWhitespace, true);
                        }
                        i++;
                    }
                    continue;
                }
                if (b == quote) {
                    if (i + 1 < end && data[i + 1] == quote) {
                        i++;
                        if (i - start + 1 > cap) {
                            throw overCap(i, start, true, fieldHasNonWhitespace, true);
                        }
                        i++;
                        continue;
                    }
                    inQuotes = false;
                    fieldClosedQuote = true;
                    i++;
                    continue;
                }
                i++;
                continue;
            }
            if (ea && b == esc) {
                simple = false;
                i++;
                if (i < end) {
                    byte next = data[i];
                    failIfLineBreak(next);
                    if (i - start + 1 > cap) {
                        throw overCap(i, start, false, true, true);
                    }
                    i++;
                }
                fieldHasNonWhitespace = true;
                continue;
            }
            if (b == '\n') {
                recStart = start;
                recEnd = i;
                pos = i + 1;
                lastRecordBytes = pos - start;
                bytesRead += lastRecordBytes;
                lastRecordTerminated = true;
                unquotedDelims = delims;
                structurallySimple = simple;
                return true;
            }
            if (b == '\r') {
                int nextPos = i + 1;
                if (nextPos < end && data[nextPos] == '\n') {
                    nextPos++;
                    if (nextPos - start > cap) {
                        throw overCap(nextPos - 1, start, false, false, false);
                    }
                }
                recStart = start;
                recEnd = i;
                pos = nextPos;
                lastRecordBytes = nextPos - start;
                bytesRead += lastRecordBytes;
                lastRecordTerminated = true;
                unquotedDelims = delims;
                structurallySimple = simple;
                return true;
            }
            if (b == delim) {
                delims++;
                fieldHasNonWhitespace = false;
                fieldClosedQuote = false;
                i++;
                continue;
            }
            if (qa) {
                if (b == quote) {
                    if (fieldHasNonWhitespace == false) {
                        if (fieldClosedQuote) {
                            simple = false;
                        }
                        inQuotes = true;
                    } else {
                        simple = false;
                    }
                } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                    if (fieldClosedQuote || (b & 0xFF) <= ' ') {
                        simple = false;
                    }
                    fieldHasNonWhitespace = true;
                }
            } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                fieldHasNonWhitespace = true;
            }
            i++;
        }

        // Trailing unterminated record at end of chunk.
        recStart = start;
        recEnd = end;
        pos = end;
        int total = end - start;
        lastRecordBytes = total;
        bytesRead += total;
        lastRecordTerminated = false;
        unquotedDelims = delims;
        structurallySimple = simple && inQuotes == false;
        return total > 0;
    }

    private CsvRecordTooLargeException overCap(int tipIdx, int start, boolean inQuotes, boolean fieldHasNonWhitespace, boolean consumed) {
        int endPos = drainOverCap(tipIdx, inQuotes, fieldHasNonWhitespace, consumed);
        pos = endPos;
        bytesRead += (endPos - start);
        return new CsvRecordTooLargeException(maxRecordBytes);
    }

    private int drainOverCap(int tipIdx, boolean inQuotes, boolean fieldHasNonWhitespace, boolean consumed) {
        if (failOnLineSpan == false) {
            return drainRecord(tipIdx, inQuotes, fieldHasNonWhitespace, consumed);
        }
        if (inQuotes) {
            return drainOpenQuote(tipIdx, consumed);
        }
        if (escapeAware) {
            return drainPhysicalLineAware(tipIdx, consumed);
        }
        return drainPhysicalLine(tipIdx);
    }

    private int drainRecord(int i, boolean inQuotes, boolean fieldHasNonWhitespace, boolean consumed) {
        final byte[] data = buf;
        final int end = limit;
        final byte quote = quoteByte;
        final byte delim = delimByte;
        final byte esc = escapeByte;
        final boolean qa = quoteAware;
        final boolean ea = escapeAware;
        boolean escaped = consumed;
        while (i < end) {
            byte b = data[i];
            if (escaped) {
                escaped = false;
            } else if (inQuotes) {
                if (ea && b == esc) {
                    escaped = true;
                } else if (b == quote) {
                    if (i + 1 >= end) {
                        return end;
                    }
                    if (data[i + 1] == quote) {
                        i++;
                    } else {
                        inQuotes = false;
                        // Advance past the closing quote so it is not reinterpreted as an opening quote.
                        i++;
                        continue;
                    }
                }
            } else if (ea && b == esc) {
                escaped = true;
                fieldHasNonWhitespace = true;
            } else if (b == '\n') {
                return i + 1;
            } else if (b == '\r') {
                return drainCarriageReturn(i);
            } else if (b == delim) {
                fieldHasNonWhitespace = false;
            } else if (qa && b == quote && fieldHasNonWhitespace == false) {
                inQuotes = true;
            } else if (CsvFormatReader.isAsciiCsvFieldLeadingWhitespace(b & 0xFF) == false) {
                fieldHasNonWhitespace = true;
            }
            i++;
        }
        return end;
    }

    private int drainPhysicalLine(int i) {
        final byte[] data = buf;
        final int end = limit;
        while (i < end) {
            byte b = data[i];
            if (b == '\n') {
                return i + 1;
            }
            if (b == '\r') {
                return drainCarriageReturn(i);
            }
            i++;
        }
        return end;
    }

    private int drainOpenQuote(int i, boolean consumed) {
        final byte[] data = buf;
        final int end = limit;
        final byte quote = quoteByte;
        final byte esc = escapeByte;
        final boolean ea = escapeAware;
        boolean pendingEscape = consumed;
        while (i < end) {
            byte b = data[i];
            if (pendingEscape) {
                pendingEscape = false;
                failIfLineBreak(b);
            } else if (ea && b == esc) {
                pendingEscape = true;
            } else if (b == quote) {
                if (i + 1 >= end) {
                    return end;
                }
                if (data[i + 1] == quote) {
                    i++;
                } else {
                    return drainPhysicalLineAware(i + 1, false);
                }
            } else {
                failIfLineBreak(b);
            }
            i++;
        }
        return end;
    }

    private int drainPhysicalLineAware(int i, boolean consumed) {
        final byte[] data = buf;
        final int end = limit;
        final byte esc = escapeByte;
        final boolean ea = escapeAware;
        boolean pendingEscape = consumed;
        while (i < end) {
            byte b = data[i];
            if (pendingEscape) {
                pendingEscape = false;
                failIfLineBreak(b);
            } else if (ea && b == esc) {
                pendingEscape = true;
            } else if (b == '\n') {
                return i + 1;
            } else if (b == '\r') {
                return drainCarriageReturn(i);
            }
            i++;
        }
        return end;
    }

    private int drainCarriageReturn(int crIdx) {
        int next = crIdx + 1;
        if (next < limit && buf[next] == '\n') {
            return next + 1;
        }
        return next;
    }
}
