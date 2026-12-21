/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.util.Arrays;

/**
 * The one place that decides, for every text rail (csv, tsv, ndjson), whether an object is text at all.
 * <p>
 * A text reader is chosen from the object's name alone, so a gzip, PNG, Parquet, zero-filled or encrypted object under a
 * {@code .csv} key reaches it. Left alone, the reader blames the user's data (a bad header, a wrong column count) or
 * resolves the object to a schema with no columns, and {@code error_mode} may even let rows through. The first job of
 * the reader is to establish that the object is of its format, and to report the object rather than the data when it is not.
 * <p>
 * Decodability alone is not the test: ISO-8859-1 decodes every byte and a zero-filled object decodes as UTF-8. So a leading
 * window is decoded with the reader's own charset, whatever {@link Charset#forName} accepted. A NUL character refuses the
 * object outright: no text format holds one, and it is what a file in a 16 or 32 bit encoding looks like when read in the
 * wrong one. Otherwise, once the window holds at least 64 characters, the object is refused when at least two of them, and
 * more than one in sixteen, are bytes the decoder rejects or C0 control characters other than the ones text uses (tab, line
 * feed, vertical tab, form feed, carriage return, escape), so that a stray byte or a stray control character in an otherwise
 * textual file is still read. Below 64 characters there is too little to judge, and only a NUL refuses the object. A U+FFFD
 * that the file really holds is text, not a decoding error. C1 controls are accepted: Windows-1252 text labelled
 * ISO-8859-1 is common and must keep working. A multi-byte character cut by the end of the window is not an error.
 * <p>
 * The failure is a property of the object, not of a row, so it is an {@link ExternalClientException} raised outside the
 * error policy: {@code error_mode} and the error budget never see it.
 */
public final class TextObjectCheck {

    /** The most leading bytes inspected. */
    public static final int PROBE_BYTES = 4096;

    /** More than one character in this many being undecodable or a control character means the object is not text. */
    private static final int MAX_BAD_DENOMINATOR = 16;

    /** A lone bad character is never enough: a short Latin-1 file read as UTF-8 has one and is still text. */
    private static final int MIN_BAD = 2;

    /**
     * The fewest bytes the probe waits for (unless the object ends first), and the fewest characters that the share of bad
     * ones is judged over: too little text says nothing about the object, so only a NUL refuses it.
     */
    private static final int MIN_WINDOW = 64;

    private static final byte[] NO_BYTES = new byte[0];

    private TextObjectCheck() {}

    /**
     * As {@link #require(InputStream, Charset, StoragePath, String, long, String, boolean)}, with the whole probe and no extra
     * controls.
     */
    public static InputStream require(InputStream in, Charset encoding, StoragePath path, String formatLabel, boolean encodingConfigurable)
        throws IOException {
        return require(in, encoding, path, formatLabel, PROBE_BYTES, "", encodingConfigurable);
    }

    /**
     * Inspects the first bytes of {@code in}, up to {@code maxProbeBytes} (at most {@link #PROBE_BYTES}; it reads on only
     * until {@link #MIN_WINDOW} bytes or the end of the object, so a stream that is a bounded sample is not read past its
     * budget), and returns a stream that yields the
     * same bytes from the start: {@code in} itself when it supports mark and reset (so a reader that recognises its concrete
     * type keeps its fast path), else a wrapper. Does not close {@code in} on failure: whoever owns it decides whether to
     * drain or abort it.
     *
     * @param formatLabel     the format the object was read as, e.g. {@code CSV}, {@code TSV} or {@code NDJSON}
     * @param allowedControls control characters that are part of the text, such as a delimiter, quote or escape character the
     *                        user configured ({@code \u0001}, the Hive default, or the ASCII unit separator); never NUL
     * @param encodingConfigurable whether the user can choose the encoding with an {@code encoding} option, so that the failure
     *                        may point at it; a format that is always read as {@code encoding} says so instead
     * @throws ExternalClientException if the leading bytes are not text in {@code encoding}
     */
    public static InputStream require(
        InputStream in,
        Charset encoding,
        StoragePath path,
        String formatLabel,
        long maxProbeBytes,
        String allowedControls,
        boolean encodingConfigurable
    ) throws IOException {
        int probe = (int) Math.min(PROBE_BYTES, Math.max(0L, maxProbeBytes));
        InputStream result;
        byte[] window;
        if (in.markSupported()) {
            in.mark(probe);
            window = firstBytes(in, probe);
            in.reset();
            result = in;
        } else {
            window = firstBytes(in, probe);
            result = new ReplayInputStream(in, window);
        }
        String problem = problem(window, encoding, allowedControls, encodingConfigurable);
        if (problem != null) {
            ExternalClientException e = new ExternalClientException(ExternalException.Condition.MALFORMED_DATA, path, "", "");
            e.setDetail("the object is not " + article(formatLabel) + " " + formatLabel + " file: " + problem);
            throw e;
        }
        return result;
    }

    /**
     * Serves the probed bytes, then the rest of the source. Unlike {@link java.io.PushbackInputStream}, a read that the
     * probed bytes can answer returns at once and does not go on to read the source for the remainder of the request:
     * a source that trickles or pauses past its first bytes would otherwise stall a reader that, before the check, had
     * enough and stopped.
     */
    private static final class ReplayInputStream extends FilterInputStream {
        private byte[] replay;
        private int position;

        ReplayInputStream(InputStream in, byte[] replay) {
            super(in);
            this.replay = replay;
        }

        @Override
        public int read() throws IOException {
            if (position < replay.length) {
                int b = replay[position++] & 0xFF;
                releaseWhenDrained();
                return b;
            }
            return in.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            if (position < replay.length) {
                int n = Math.min(len, replay.length - position);
                System.arraycopy(replay, position, b, off, n);
                position += n;
                releaseWhenDrained();
                return n;
            }
            return in.read(b, off, len);
        }

        @Override
        public long skip(long n) throws IOException {
            if (n <= 0) {
                return 0;
            }
            if (position < replay.length) {
                int skipped = (int) Math.min(n, replay.length - position);
                position += skipped;
                releaseWhenDrained();
                return skipped;
            }
            return in.skip(n);
        }

        @Override
        public int available() throws IOException {
            return (replay.length - position) + in.available();
        }

        /** The probed bytes are of no use once served: do not hold them for as long as the stream stays open. */
        private void releaseWhenDrained() {
            if (position >= replay.length) {
                replay = NO_BYTES;
                position = 0;
            }
        }

        @Override
        public boolean markSupported() {
            return false;
        }

        @Override
        public synchronized void mark(int readlimit) {}

        @Override
        public synchronized void reset() throws IOException {
            throw new IOException("mark/reset not supported");
        }
    }

    /**
     * The first bytes of the object, at most {@code max}: what the source has ready, and no wait for a full window beyond
     * {@link #MIN_WINDOW} bytes (or the end of the object). A source that trickles or pauses (a slow store, a throttled
     * read) must not be stalled by the check, and a source that hands out a short first chunk (a decompressor, a wrapper)
     * must not decide the verdict on a byte or two. Stores return kilobytes, and the floor is a few lines of text.
     */
    private static byte[] firstBytes(InputStream in, int max) throws IOException {
        if (max == 0) {
            return NO_BYTES;
        }
        int floor = Math.min(MIN_WINDOW, max);
        byte[] buffer = new byte[max];
        int n = 0;
        while (n < floor) {
            int read = in.read(buffer, n, max - n);
            if (read <= 0) {
                break;
            }
            n += read;
        }
        return n == 0 ? NO_BYTES : Arrays.copyOf(buffer, n);
    }

    /** {@code null} when {@code bytes} are text in {@code encoding}, else why not. Package-visible for testing. */
    static String problem(byte[] bytes, Charset encoding, String allowedControls, boolean encodingConfigurable) {
        if (bytes.length == 0) {
            return null;
        }
        CharsetDecoder decoder = encoding.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT);
        ByteBuffer in = ByteBuffer.wrap(bytes);
        CharBuffer chars = CharBuffer.allocate((int) Math.ceil(bytes.length * (double) decoder.maxCharsPerByte()) + 1);
        int undecodable = 0;
        CoderResult result;
        // Not the end of input: a character cut at the end of the window is incomplete, not malformed. Each rejected
        // sequence is counted and stepped over, so a U+FFFD the file really holds is not mistaken for one.
        while ((result = decoder.decode(in, chars, false)).isError()) {
            undecodable++;
            in.position(in.position() + result.length());
        }
        chars.flip();
        int total = chars.remaining() + undecodable;
        int bad = undecodable;
        while (chars.hasRemaining()) {
            char c = chars.get();
            if (c == 0) {
                return "its first bytes hold NUL characters"
                    + (encodingConfigurable
                        ? "; if the text is in a 16 or 32 bit encoding such as UTF-16, set the [encoding] option"
                        : "; the text must be in encoding [" + encoding.name() + "]");
            }
            if (c < 0x20 && isTextControl(c) == false && allowedControls.indexOf(c) < 0) {
                bad++;
            }
        }
        // A stray byte of another encoding, or a stray control character, in an otherwise textual file is the file's
        // business, and the read goes on. An object that is mostly not text in this encoding is not text.
        if (total >= MIN_WINDOW && bad >= MIN_BAD && bad * MAX_BAD_DENOMINATOR > total) {
            return "its first bytes are mostly not text in encoding ["
                + encoding.name()
                + "]"
                + (encodingConfigurable ? "; if the text is in another encoding, set the [encoding] option" : "");
        }
        return null;
    }

    private static boolean isTextControl(char c) {
        return c == '\t' || c == '\n' || c == 0x0B || c == '\f' || c == '\r' || c == 0x1B;
    }

    private static String article(String formatLabel) {
        // By the sound of the first letter: "an NDJSON", "a CSV".
        return "AEFHILMNORSX".indexOf(formatLabel.charAt(0)) >= 0 ? "an" : "a";
    }
}
