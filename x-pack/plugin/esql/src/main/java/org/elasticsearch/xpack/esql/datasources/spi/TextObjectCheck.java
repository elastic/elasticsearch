/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;

/**
 * The one place that decides, for every text rail (csv, tsv, ndjson), whether an object is text at all.
 * <p>
 * A text reader is chosen from the object's name alone, so a gzip, PNG, Parquet, zero-filled or encrypted object under a
 * {@code .csv} key reaches it. Left alone, the reader blames the user's data (a bad header, a wrong column count) or
 * resolves the object to a schema with no columns, and {@code error_mode} may even let rows through. The first job of
 * the reader is to establish that the object is of its format, and to report the object rather than the data when it is not.
 * <p>
 * Decodability alone is not the test: ISO-8859-1 decodes every byte and a zero-filled object decodes as UTF-8. So a leading
 * window is decoded with the reader's own charset, whatever {@link Charset#forName} accepted, and is refused when
 * more than a small share of it (one character in sixteen) is malformed or unmappable input, or when the text holds a
 * C0 control character other than the ones text uses (tab, line feed, vertical tab, form feed, carriage return, escape).
 * C1 controls are accepted: Windows-1252 text labelled ISO-8859-1 is common and must keep working. A multi-byte character
 * cut by the end of the window is not an error.
 * <p>
 * The failure is a property of the object, not of a row, so it is an {@link ExternalClientException} raised outside the
 * error policy: {@code error_mode} and the error budget never see it.
 */
public final class TextObjectCheck {

    /** How many leading bytes are inspected. */
    public static final int PROBE_BYTES = 4096;

    /** More than one decoded character in this many replaced for malformed input means the object is not text. */
    private static final int MAX_REPLACED_DENOMINATOR = 16;

    /** A lone malformed byte is never enough: a short Latin-1 file read as UTF-8 has one and is still text. */
    private static final int MIN_REPLACED = 2;

    private TextObjectCheck() {}

    /**
     * Inspects the first {@link #PROBE_BYTES} of {@code in} and returns a stream that yields the same bytes from the start:
     * {@code in} itself when it supports mark and reset (so a reader that recognises its concrete type keeps its fast path),
     * else a wrapper. Does not close {@code in} on failure: whoever owns it decides whether to drain or abort it.
     *
     * @param formatLabel the format the object was read as, e.g. {@code CSV}, {@code TSV} or {@code NDJSON}
     * @throws ExternalClientException if the leading bytes are not text in {@code encoding}
     */
    public static InputStream require(InputStream in, Charset encoding, StoragePath path, String formatLabel) throws IOException {
        return require(in, encoding, path, formatLabel, PROBE_BYTES, "");
    }

    /**
     * As {@link #require(InputStream, Charset, StoragePath, String)}, inspecting at most {@code maxProbeBytes}, so a stream
     * that is a bounded sample is not read past its budget.
     */
    public static InputStream require(InputStream in, Charset encoding, StoragePath path, String formatLabel, long maxProbeBytes)
        throws IOException {
        return require(in, encoding, path, formatLabel, maxProbeBytes, "");
    }

    /**
     * As above, also accepting the control characters in {@code allowedControls}: a delimiter, quote or escape character
     * the user configured, such as {@code \u0001} (the Hive default) or the ASCII unit separator, is part of the text.
     * NUL is never accepted, whatever is passed.
     */
    public static InputStream require(
        InputStream in,
        Charset encoding,
        StoragePath path,
        String formatLabel,
        long maxProbeBytes,
        String allowedControls
    ) throws IOException {
        int probe = (int) Math.min(PROBE_BYTES, Math.max(0L, maxProbeBytes));
        InputStream result;
        byte[] window;
        if (in.markSupported()) {
            in.mark(probe);
            window = in.readNBytes(probe);
            in.reset();
            result = in;
        } else {
            window = in.readNBytes(probe);
            PushbackInputStream pushback = new PushbackInputStream(in, Math.max(1, window.length));
            pushback.unread(window, 0, window.length);
            result = pushback;
        }
        String problem = problem(window, encoding, allowedControls);
        if (problem != null) {
            ExternalClientException e = new ExternalClientException(ExternalException.Condition.MALFORMED_DATA, path, "", "");
            e.setDetail("the object is not " + article(formatLabel) + " " + formatLabel + " file: " + problem);
            throw e;
        }
        return result;
    }

    /** {@code null} when {@code bytes} are text in {@code encoding}, else why not. Package-visible for testing. */
    static String problem(byte[] bytes, Charset encoding) {
        return problem(bytes, encoding, "");
    }

    static String problem(byte[] bytes, Charset encoding, String allowedControls) {
        if (bytes.length == 0) {
            return null;
        }
        CharsetDecoder decoder = encoding.newDecoder()
            .onMalformedInput(CodingErrorAction.REPLACE)
            .onUnmappableCharacter(CodingErrorAction.REPLACE);
        CharBuffer chars = CharBuffer.allocate((int) Math.ceil(bytes.length * (double) decoder.maxCharsPerByte()) + 1);
        // Not the end of input: a character cut at the end of the window is incomplete, not malformed.
        decoder.decode(ByteBuffer.wrap(bytes), chars, false);
        chars.flip();
        int total = chars.remaining();
        int replaced = 0;
        while (chars.hasRemaining()) {
            char c = chars.get();
            if (c < 0x20 && isTextControl(c) == false && (c == 0 || allowedControls.indexOf(c) < 0)) {
                return "its first bytes hold control characters that text does not use";
            }
            if (c == '\uFFFD') {
                replaced++;
            }
        }
        // A stray byte of another encoding in an otherwise textual file is the file's business, and the read replaces it.
        // An object that mostly fails to decode is not text in this encoding.
        if (replaced >= MIN_REPLACED && replaced * MAX_REPLACED_DENOMINATOR > total) {
            return "its first bytes are not valid text in encoding ["
                + encoding.name()
                + "]; if the text is in another encoding, set the [encoding] option";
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
