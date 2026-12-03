/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson;

import org.elasticsearch.simdjson.JsonParsingException.Reason;
import org.elasticsearch.simdjson.internal.fieldnames.FieldNameHash;
import org.elasticsearch.simdjson.internal.fieldnames.FieldNameLookup;
import org.elasticsearch.simdjson.internal.fieldnames.FieldNamePredictor;
import org.elasticsearch.simdjson.internal.parsers.BitIndexes;
import org.elasticsearch.simdjson.internal.parsers.DoubleParser;
import org.elasticsearch.simdjson.internal.parsers.StringParser;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

import static org.elasticsearch.simdjson.internal.parsers.CharacterUtils.contains;
import static org.elasticsearch.simdjson.internal.parsers.CharacterUtils.isStructuralOrWhitespace;

/**
 * Fused stage-2 + token-walk that reads structural indices produced by
 * {@link SimdJsonParser} and emits events to a {@link JsonDocumentHandler}, without
 * building an intermediate representation.
 *
 * <p>Field names go from the source buffer directly into the name cache. String values go to the
 * handler unread, as {@link Utf8Value}s bounded by the next structural index; numbers are parsed inline.
 *
 * <p>Field name resolution uses a {@link FieldNameLookup} which freezes into a
 * compact hash table after the first document. Lookups use a prefix-8 fast
 * rejection to minimize full key comparisons. Cross-thread sharing happens at batch
 * boundaries via {@link #releaseNames()}.
 *
 * <h2>Lifecycle</h2>
 *
 * <p>Single-document callers should use a pooled {@link JsonDocumentParser} instead, which owns a
 * walker and drives the protocol below. Driving it directly is for multi-document batches, which
 * have no pooled equivalent.
 *
 * <ol>
 *   <li>Construct a walker with a
 *       {@link org.elasticsearch.simdjson.internal.fieldnames.FrozenFieldNameTable.Child}.</li>
 *   <li>For each document, call {@link #walkDocument(byte[], SimdJsonParser, JsonDocumentHandler)}
 *       after {@link SimdJsonParser#prepareDocumentWindow} has prepared the structural index window.</li>
 *   <li>After processing a batch, call {@link #releaseNames()} to merge newly discovered
 *       field names back to the shared parent table. Omitting this call is safe but means
 *       field names learned in this batch won't be available to other threads.</li>
 *   <li>The walker is reusable across batches - do not create a new instance per batch.</li>
 * </ol>
 *
 * <p><strong>Not thread-safe.</strong> One instance per thread.
 */
public final class SimdJsonDirectWalker {

    static final int DEFAULT_MAX_DEPTH = 64;

    private final FieldNameLookup nameCache;
    private final FieldNamePredictor namePredictor = new FieldNamePredictor();
    private final StringParser stringParser = new StringParser();
    /**
     * Once the explicit exponent has this many or more accumulated, further digits are ignored: any exponent of
     * this magnitude overflows or underflows binary64 whatever the mantissa is, and stopping here keeps the
     * accumulator from wrapping {@code long}, which would turn {@code 1e18446744073709551617} into {@code 10.0}.
     */
    private static final long MAX_EXPONENT_ACCUMULATOR = 1_000_000_000_000_000L;

    private final DoubleParser doubleParser = new DoubleParser();
    private final int maxDepth;
    private byte[] stringBuf = new byte[4096];
    private int currentDepth;
    private int docCount;
    private int docStart;

    public SimdJsonDirectWalker(FieldNameLookup nameCache) {
        this(nameCache, DEFAULT_MAX_DEPTH);
    }

    public SimdJsonDirectWalker(FieldNameLookup nameCache, int maxDepth) {
        this.nameCache = nameCache;
        this.maxDepth = maxDepth;
    }

    /**
     * Walks a single JSON object document using the structural indices from the given batch
     * parser. The parser's read window must already be set to cover this document (via
     * {@link SimdJsonParser#prepareDocumentWindow} or
     * {@link SimdJsonParser#prepareDocumentWindowChunked}).
     *
     * <p>Byte positions come from the structural indices in the parser's prepared read window,
     * which are absolute offsets into {@code buffer}. The document does not need to start at
     * offset 0.
     *
     * <p>String values and array elements are handed to the handler unread
     * ({@link JsonDocumentHandler#rawStringField}, {@link JsonDocumentHandler#rawArrayElemString}): a malformed escape
     * in one is reported by {@link Utf8Value#copyTo}, so during the walk only if the handler copies the value then.
     *
     * @param buffer the contiguous byte buffer containing the JSON data
     * @param parser the batch parser with a prepared document window
     * @param handler receives parsed JSON events
     * @throws JsonParsingException if the JSON is malformed, nesting exceeds {@code maxDepth}, or
     *         anything other than whitespace follows the top-level object in the document's window.
     *         The object's events have been emitted by then.
     */
    public void walkDocument(byte[] buffer, SimdJsonParser parser, JsonDocumentHandler handler) {
        walkDocument(buffer, parser.currentDocumentOffset(), parser.bitIndexes(), handler);
    }

    /** Package-private: walks using raw {@link BitIndexes}, assuming the document starts at
     *  buffer offset 0 (used directly by tests, which don't go through {@link SimdJsonParser}). */
    void walkDocument(byte[] buffer, BitIndexes bitIndexes, JsonDocumentHandler handler) {
        walkDocument(buffer, 0, bitIndexes, handler);
    }

    private void walkDocument(byte[] buffer, int docStart, BitIndexes bitIndexes, JsonDocumentHandler handler) {
        this.docStart = docStart;
        try {
            walkDocumentBody(buffer, bitIndexes, handler);
        } catch (ArrayIndexOutOfBoundsException e) {
            // Scalar scanning (numbers, literals, field names) trusts that a well-formed
            // document is terminated by a structural character, and so reads without bounds checks
            // beyond the value. A truncated document that ends exactly at the end of the buffer
            // violates that and runs off the array. Checking on every byte would cost the hot path,
            // so the failure is translated here instead. Handlers must not throw this exception.
            throw new JsonParsingException("Unexpected end of document", e);
        }
    }

    private void walkDocumentBody(byte[] buffer, BitIndexes bitIndexes, JsonDocumentHandler handler) {
        namePredictor.beginDocument();
        if (bitIndexes.isEnd()) {
            throw new JsonParsingException("No structural element found.");
        }

        int idx = bitIndexes.getAndAdvance();
        if (buffer[idx] != '{') {
            if (startsWithByteOrderMark(buffer, idx)) {
                throw new JsonParsingException(Reason.BYTE_ORDER_MARK, "Document starts with a byte order mark");
            }
            throwUnexpectedByte(buffer[idx], "Expected document to start with '{' but got '" + (char) buffer[idx] + "'");
        }

        if (buffer[bitIndexes.peek()] == '}') {
            bitIndexes.advance();
            checkNoTrailingContent(buffer, bitIndexes);
            freezeAfterFirstDoc();
            return;
        }

        currentDepth = 0;
        walkObject(buffer, bitIndexes, handler);
        checkNoTrailingContent(buffer, bitIndexes);
        freezeAfterFirstDoc();
    }

    private static boolean startsWithByteOrderMark(byte[] buffer, int idx) {
        return idx + 2 < buffer.length && buffer[idx] == (byte) 0xEF && buffer[idx + 1] == (byte) 0xBB && buffer[idx + 2] == (byte) 0xBF;
    }

    private static void checkNoTrailingContent(byte[] buffer, BitIndexes bitIndexes) {
        if (bitIndexes.isEnd() == false) {
            throwUnexpectedByte(
                buffer[bitIndexes.peek()],
                "Unexpected content after end of document: '" + (char) buffer[bitIndexes.peek()] + "'"
            );
        }
    }

    private void freezeAfterFirstDoc() {
        if (docCount++ == 0) {
            // release() already freezes an unfrozen-and-dirty cache, and additionally falls back
            // to adopting an already-published parent table when the first document taught us
            // nothing (e.g. {}); calling it here instead of freeze() directly gets both for free.
            nameCache.release();
        }
    }

    /**
     * Merges any newly discovered field names back to the shared parent table.
     * Should be called after processing a batch of documents.
     */
    public void releaseNames() {
        nameCache.release();
        namePredictor.clear();
    }

    /** Called for non-empty objects and arrays only: empty ones do not count towards {@link #maxDepth}. */
    private void enterContainer() {
        if (++currentDepth > maxDepth) {
            throw new JsonParsingException(Reason.MAX_DEPTH_EXCEEDED, "Document exceeds maximum nesting depth of " + maxDepth);
        }
    }

    /** Rejects the unexpected byte {@code b}, which starts a comment if it is a {@code '/'}. */
    private static void throwUnexpectedByte(byte b, String message) {
        throw new JsonParsingException(b == '/' ? Reason.COMMENT : Reason.MALFORMED, message);
    }

    private void walkObject(byte[] buffer, BitIndexes bi, JsonDocumentHandler handler) {
        enterContainer();
        try {
            while (true) {
                // This is the start of a member: the first one, or the one after a ','. The caller
                // already handled the empty object "{}", so the token must be a field name.
                int keyIdx = bi.getAndAdvance();
                if (buffer[keyIdx] != '"') {
                    throwUnexpectedByte(buffer[keyIdx], "Expected field name but got '" + (char) buffer[keyIdx] + "'");
                }

                String fieldName = resolveFieldName(buffer, keyIdx);

                int colonIdx = bi.getAndAdvance();
                if (buffer[colonIdx] != ':') {
                    throwUnexpectedByte(buffer[colonIdx], "Missing colon after key in object");
                }

                int valIdx = bi.getAndAdvance();
                byte valByte = buffer[valIdx];

                switch (valByte) {
                    case '{' -> {
                        if (buffer[bi.peek()] == '}') {
                            bi.advance();
                            handler.emptyObject(fieldName);
                        } else {
                            handler.startObject(fieldName);
                            walkObject(buffer, bi, handler);
                            handler.endObject();
                        }
                    }
                    case '[' -> {
                        handler.startArray(fieldName);
                        walkArray(buffer, bi, handler);
                        handler.endArray();
                    }
                    case '"' -> handler.rawStringField(fieldName, rawString(buffer, valIdx, bi.peek()));
                    case 't' -> {
                        validateTrue(buffer, valIdx);
                        handler.booleanField(fieldName, true, buffer, valIdx, 4);
                    }
                    case 'f' -> {
                        validateFalse(buffer, valIdx);
                        handler.booleanField(fieldName, false, buffer, valIdx, 5);
                    }
                    case 'n' -> {
                        validateNull(buffer, valIdx);
                        handler.nullField(fieldName);
                    }
                    case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' -> {
                        handleNumber(buffer, valIdx, fieldName, handler);
                    }
                    default -> throwUnexpectedByte(valByte, "Unexpected value byte: " + (char) valByte);
                }

                int sep = bi.getAndAdvance();
                if (buffer[sep] == '}') {
                    return;
                }
                if (buffer[sep] != ',') {
                    throwUnexpectedByte(buffer[sep], "Expected ',' or '}' but got '" + (char) buffer[sep] + "'");
                }
            }
        } finally {
            currentDepth--;
        }
    }

    private void walkArray(byte[] buffer, BitIndexes bi, JsonDocumentHandler handler) {
        if (buffer[bi.peek()] == ']') {
            bi.advance();
            return;
        }
        enterContainer();
        try {
            while (true) {
                // The empty array was handled above, so a ']' here follows a comma and is a trailing
                // comma, which is not valid JSON. It falls through to the default branch.
                int idx = bi.getAndAdvance();
                byte b = buffer[idx];

                switch (b) {
                    case '"' -> handler.rawArrayElemString(rawString(buffer, idx, bi.peek()));
                    case 't' -> {
                        validateTrue(buffer, idx);
                        handler.arrayElemBoolean(true);
                    }
                    case 'f' -> {
                        validateFalse(buffer, idx);
                        handler.arrayElemBoolean(false);
                    }
                    case 'n' -> {
                        validateNull(buffer, idx);
                        handler.arrayElemNull();
                    }
                    case '{' -> {
                        handler.arrayElemStartObject();
                        if (buffer[bi.peek()] == '}') {
                            bi.advance();
                        } else {
                            walkObjectInArray(buffer, bi, handler);
                        }
                        handler.arrayElemEndObject();
                    }
                    case '[' -> {
                        handler.arrayElemStartArray();
                        walkArray(buffer, bi, handler);
                        handler.arrayElemEndArray();
                    }
                    case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' -> {
                        handleArrayNumber(buffer, idx, handler);
                    }
                    default -> throwUnexpectedByte(b, "Unexpected byte in array: " + (char) b);
                }

                int sep = bi.getAndAdvance();
                if (buffer[sep] == ']') return;
                if (buffer[sep] != ',') {
                    throwUnexpectedByte(buffer[sep], "Expected ',' or ']' in array but got '" + (char) buffer[sep] + "'");
                }
            }
        } finally {
            currentDepth--;
        }
    }

    /**
     * Walks the fields of an object nested inside an array. Uses the same named field
     * methods on the handler so the handler can serialize them appropriately.
     */
    private void walkObjectInArray(byte[] buffer, BitIndexes bi, JsonDocumentHandler handler) {
        enterContainer();
        try {
            while (true) {
                // As in walkObject: the empty object was handled by the caller, so '}' here is a trailing comma.
                int keyIdx = bi.getAndAdvance();
                if (buffer[keyIdx] != '"') {
                    throwUnexpectedByte(buffer[keyIdx], "Expected field name in nested object");
                }

                int keyStart = keyIdx + 1;
                int keyLen = scalarStringLength(buffer, keyStart);
                boolean keyEscaped = contains(buffer, keyStart, keyLen, (byte) '\\');
                String fieldName;
                if (keyEscaped) {
                    int parsed = stringParser.parseFieldName(buffer, keyIdx, ensureStringBuf(keyLen));
                    fieldName = new String(stringBuf, 0, parsed, StandardCharsets.UTF_8);
                } else {
                    fieldName = new String(buffer, keyStart, keyLen, StandardCharsets.UTF_8);
                }

                int colonIdx = bi.getAndAdvance();
                if (buffer[colonIdx] != ':') {
                    throwUnexpectedByte(buffer[colonIdx], "Missing colon in nested object");
                }

                int valIdx = bi.getAndAdvance();
                byte valByte = buffer[valIdx];

                switch (valByte) {
                    case '"' -> handler.rawStringField(fieldName, rawString(buffer, valIdx, bi.peek()));
                    case 't' -> {
                        validateTrue(buffer, valIdx);
                        handler.booleanField(fieldName, true, buffer, valIdx, 4);
                    }
                    case 'f' -> {
                        validateFalse(buffer, valIdx);
                        handler.booleanField(fieldName, false, buffer, valIdx, 5);
                    }
                    case 'n' -> {
                        validateNull(buffer, valIdx);
                        handler.nullField(fieldName);
                    }
                    case '{' -> {
                        if (buffer[bi.peek()] == '}') {
                            bi.advance();
                            handler.emptyObject(fieldName);
                        } else {
                            handler.startObject(fieldName);
                            walkObjectInArray(buffer, bi, handler);
                            handler.endObject();
                        }
                    }
                    case '[' -> {
                        handler.startArray(fieldName);
                        walkArray(buffer, bi, handler);
                        handler.endArray();
                    }
                    case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' -> {
                        handleNumber(buffer, valIdx, fieldName, handler);
                    }
                    default -> throwUnexpectedByte(valByte, "Unexpected byte in nested value: " + (char) valByte);
                }

                int sep = bi.getAndAdvance();
                if (buffer[sep] == '}') return;
                if (buffer[sep] != ',') {
                    throwUnexpectedByte(buffer[sep], "Expected ',' or '}' in nested object");
                }
            }
        } finally {
            currentDepth--;
        }
    }

    // ------------------------------------------------------------------
    // Number parsing
    // ------------------------------------------------------------------
    //
    // Design note: the SWAR word/mask decode below (subtract 0x30 from each byte, then mask
    // off the non-digit ones) and the digit-scanning loop built on it are the same logic in
    // all four of handleNumber, handleNumberNearBufferEnd, handleArrayNumber, and
    // handleArrayNumberNearBufferEnd, but each keeps its own copy inline rather than calling a
    // shared helper. That's deliberate: on this hot path, a separate callee can independently
    // reach its own standalone JIT compilation before its caller does, and then get
    // permanently excluded from inlining ("already compiled into a big method"). Keeping the
    // logic in the caller's own bytecode avoids that compilation-order race. handleFloatingPoint
    // and the *LargeNumber BigInteger fallbacks stay as real (cold, rarely-hit) calls since
    // they're not on this hot path.

    private void handleNumber(byte[] buffer, int idx, String fieldName, JsonDocumentHandler handler) {
        boolean negative = buffer[idx] == '-';
        int pos = negative ? idx + 1 : idx;

        if (pos > buffer.length - 8) {
            // Too close to the buffer end for the unconditional 8-byte load below; see
            // handleNumberNearBufferEnd's Javadoc.
            handleNumberNearBufferEnd(buffer, idx, pos, negative, fieldName, handler);
            return;
        }

        // Load the next 8 bytes once, up front. This one load covers both:
        // - the 1-2 digit fast path below - by far the most common shape for flags,
        // booleans-as-0/1, and small enum/status codes (e.g. analytics-style documents with
        // many such fields per document) - with c1/c2 extracted from register shifts of the
        // word already loaded here, instead of separate byte reads; and
        // - the general path's SWAR loop, whose first iteration would otherwise reload and
        // re-check this exact word. So numbers of any other length still cost only one load
        // and one mask check before falling into the SWAR loop or scalar tail - the fast
        // path above adds no extra cost for them.
        long word = (long) LONG_LE.get(buffer, pos);
        long t = word - 0x3030303030303030L;
        long mask = nonDigitBytes(t);

        if ((mask & 0xFFL) == 0) { // byte 0 (c0) is a digit, as it must be for a valid number
            if ((mask & 0xFF00L) != 0) { // byte 1 (c1) is not a digit
                byte c1 = (byte) (word >>> 8);
                if (isNumberContinuation(c1) == false) {
                    checkTerminator(buffer, idx, c1);
                    long val = t & 0xFFL;
                    handler.longField(fieldName, negative ? -val : val, true, buffer, idx, pos + 1 - idx);
                    return;
                }
            } else if ((mask & 0xFF0000L) != 0) { // c1 is a digit, byte 2 (c2) is not
                byte c2 = (byte) (word >>> 16);
                if (isNumberContinuation(c2) == false) {
                    if ((t & 0xFFL) == 0) { // c0's digit, reused from t
                        throwLeadingZero(buffer, idx);
                    }
                    checkTerminator(buffer, idx, c2);
                    long val = (t & 0xFFL) * 10L + ((t >>> 8) & 0xFFL);
                    handler.longField(fieldName, negative ? -val : val, true, buffer, idx, pos + 2 - idx);
                    return;
                }
            }
        }

        // General path, kept inline here (not factored into a helper) so it can reuse the
        // word/mask already loaded above as this SWAR loop's first iteration, and to help the
        // JIT make better inlining decisions - see the design note above.
        long digits = 0;
        int digitStart = pos;
        int firstDigit = (int) (t & 0xFFL); // c0's digit value, already sitting in t

        if (mask == 0) {
            digits = parse8Digits(t);
            pos += 8;
            int loopBound = buffer.length - 8;
            while (pos <= loopBound) {
                long word2 = (long) LONG_LE.get(buffer, pos);
                long t2 = word2 - 0x3030303030303030L;
                if (nonDigitBytes(t2) != 0) {
                    break;
                }
                digits = digits * 100_000_000L + parse8Digits(t2);
                pos += 8;
            }
        }

        byte ch = buffer[pos];
        while (ch >= '0' && ch <= '9') {
            digits = digits * 10 + (ch - '0');
            ch = buffer[++pos];
        }

        int digitCount = pos - digitStart;
        checkHasIntegerDigits(buffer, idx, digitCount);
        checkNoLeadingZero(buffer, idx, firstDigit, digitCount);

        if (ch == '.' || ch == 'e' || ch == 'E') {
            handleFloatingPoint(buffer, idx, negative, digits, pos, fieldName, handler);
            return;
        }
        checkTerminator(buffer, idx, ch);

        if (digitCount >= 19) {
            handleLargeNumber(buffer, idx, pos, negative, fieldName, handler, digits, digitCount);
            return;
        }

        long val = negative ? -digits : digits;
        boolean fitsInt = val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE;
        handler.longField(fieldName, val, fitsInt, buffer, idx, pos - idx);
    }

    private static boolean isNumberContinuation(byte b) {
        return b == '.' || b == 'e' || b == 'E';
    }

    /**
     * Rejects a redundant leading zero in the integer part (RFC 8259: {@code "0"} or
     * {@code [1-9][0-9]*}, e.g. {@code "007"} is invalid).
     */
    private void checkNoLeadingZero(byte[] buffer, int idx, int firstDigit, int digitCount) {
        if (digitCount > 1 && firstDigit == 0) {
            throwLeadingZero(buffer, idx);
        }
    }

    private void throwLeadingZero(byte[] buffer, int idx) {
        throwInvalidNumber(buffer, idx, "Leading zeroes not allowed");
    }

    /**
     * Rejects a number with no digits at all in its integer part (RFC 8259 requires {@code "0"}
     * or {@code [1-9][0-9]*}).
     */
    private void checkHasIntegerDigits(byte[] buffer, int idx, int digitCount) {
        if (digitCount == 0) {
            throwInvalidNumber(buffer, idx, "No digits found");
        }
    }

    /**
     * Rejects a number immediately followed by a byte that's neither a valid continuation
     * (handled by the caller before reaching here) nor a structural/whitespace delimiter.
     */
    private void checkTerminator(byte[] buffer, int idx, byte terminator) {
        if (isStructuralOrWhitespace(terminator) == false) {
            throwInvalidNumber(buffer, idx, terminator == '/' ? Reason.COMMENT : Reason.MALFORMED, "Unexpected character after number");
        }
    }

    private void throwInvalidNumber(byte[] buffer, int idx, String reason) {
        throwInvalidNumber(buffer, idx, Reason.MALFORMED, reason);
    }

    private void throwInvalidNumber(byte[] buffer, int idx, Reason reason, String message) {
        LineAndColumn loc = computeLineAndColumn(buffer, idx);
        throw new JsonParsingException(
            reason,
            "[" + loc.line() + ":" + loc.column() + "] Invalid numeric value at " + idx + ": " + message
        );
    }

    private record LineAndColumn(int line, int column) {}

    /**
     * Computes a 1-indexed line and column for {@code idx} by scanning
     * {@code buffer[docStart..idx)} for line terminators - {@code "\n"}, {@code "\r"}, or
     * {@code "\r\n"}, each counting as exactly one line break. Only called from a cold
     * exception path, since the document is about to be rejected anyway. The column counts
     * UTF-8 bytes since the last line terminator, not decoded code points.
     */
    private LineAndColumn computeLineAndColumn(byte[] buffer, int idx) {
        int line = 1;
        int lastNewline = docStart - 1;
        for (int i = docStart; i < idx; i++) {
            byte b = buffer[i];
            if (b == '\n' || (b == '\r' && buffer[i + 1] != '\n')) {
                line++;
                lastNewline = i;
            }
        }
        return new LineAndColumn(line, idx - lastNewline);
    }

    /** Safe fallback used only when {@code pos} is too close to the end of {@code buffer} for
     *  an unconditional 8-byte load ({@link #handleNumber} skips its preload and calls straight
     *  here in that case): identical to the general path inlined directly into
     *  {@link #handleNumber}, except that its first SWAR iteration loads {@code pos}'s word
     *  itself, guarded by the loop bound, rather than reusing an already-loaded word. Rare in
     *  practice - only the last few bytes of a batch - so unlike that hot path, a real method
     *  call here (and its own calls to {@link #handleFloatingPoint}/{@link #handleLargeNumber})
     *  is not a concern. */
    private void handleNumberNearBufferEnd(
        byte[] buffer,
        int idx,
        int pos,
        boolean negative,
        String fieldName,
        JsonDocumentHandler handler
    ) {
        long digits = 0;
        int digitStart = pos;
        int loopBound = buffer.length - 8;

        while (pos <= loopBound) {
            long word = (long) LONG_LE.get(buffer, pos);
            long t = word - 0x3030303030303030L;
            if (nonDigitBytes(t) != 0) {
                // Not all 8 bytes are digits — parse the leading digits from this word scalar
                break;
            }
            digits = digits * 100_000_000L + parse8Digits(t);
            pos += 8;
        }

        // Scalar tail for remaining digits
        byte ch = buffer[pos];
        while (ch >= '0' && ch <= '9') {
            digits = digits * 10 + (ch - '0');
            ch = buffer[++pos];
        }

        int digitCount = pos - digitStart;
        checkHasIntegerDigits(buffer, idx, digitCount);
        checkNoLeadingZero(buffer, idx, buffer[digitStart] - '0', digitCount);

        if (ch == '.' || ch == 'e' || ch == 'E') {
            handleFloatingPoint(buffer, idx, negative, digits, pos, fieldName, handler);
            return;
        }
        checkTerminator(buffer, idx, ch);

        if (digitCount >= 19) {
            handleLargeNumber(buffer, idx, pos, negative, fieldName, handler, digits, digitCount);
            return;
        }

        long val = negative ? -digits : digits;
        boolean fitsInt = val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE;
        handler.longField(fieldName, val, fitsInt, buffer, idx, pos - idx);
    }

    /**
     * Reached only for {@code digitCount >= 19}: a 19-digit value may still fit in a signed
     * long (the common case), but could also overflow it (either because it has 20+ digits, or
     * because it has exactly 19 but exceeds {@code Long.MAX_VALUE}/{@code Long.MIN_VALUE}), in
     * which case it's re-parsed as a {@link BigInteger}. Callers have already verified the
     * number has at least one integer digit and is properly terminated.
     */
    private void handleLargeNumber(
        byte[] buffer,
        int idx,
        int pos,
        boolean negative,
        String fieldName,
        JsonDocumentHandler handler,
        long digits,
        int digitCount
    ) {
        int len = pos - idx;
        if (digitCount > 19 || (negative ? digits == Long.MIN_VALUE ? false : digits < 0 : digits < 0)) {
            BigInteger bigVal = new BigInteger(new String(buffer, idx, len, java.nio.charset.StandardCharsets.US_ASCII));
            handler.bigIntegerField(fieldName, bigVal, buffer, idx, len);
            return;
        }

        long val = negative ? -digits : digits;
        boolean fitsInt = val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE;
        handler.longField(fieldName, val, fitsInt, buffer, idx, len);
    }

    /**
     * Sets the high bit of each byte of {@code t} (8 input bytes minus {@code 0x30}) that is not a digit.
     * Only the lowest set byte is reliable. Unlike {@code t & 0xF0F0...}, this rejects {@code ':'}..{@code '?'}.
     */
    private static long nonDigitBytes(long t) {
        return ((t + 0x7676767676767676L) | t) & 0x8080808080808080L;
    }

    /**
     * Converts 8 pre-validated digit bytes (each 0x00..0x09) packed in a little-endian long
     * into their decimal value. Byte 0 (bits 0-7) is the most significant digit.
     * Uses SWAR pair/quad widening to avoid a per-byte multiply loop.
     */
    private static long parse8Digits(long t) {
        // t has digits 0-9 in each byte, LE order (byte 0 = first/leftmost digit)
        // Step 1: combine adjacent byte-pairs into 16-bit values: d0*10+d1, d2*10+d3, ...
        // even bytes (d0, d2, d4, d6) are at positions 0,16,32,48
        // odd bytes (d1, d3, d5, d7) are at positions 8,24,40,56
        long m1 = (t & 0x00FF00FF00FF00FFL) * 10 + ((t >>> 8) & 0x00FF00FF00FF00FFL);
        // m1 has 4x 16-bit values at positions 0, 16, 32, 48: (d0*10+d1), (d2*10+d3), (d4*10+d5), (d6*10+d7)

        // Step 2: combine adjacent 16-bit pairs into 32-bit values
        long m2 = (m1 & 0x0000FFFF0000FFFFL) * 100 + ((m1 >>> 16) & 0x0000FFFF0000FFFFL);
        // m2 has 2x 32-bit values at positions 0 and 32

        // Step 3: combine into single 64-bit value
        long m3 = (m2 & 0xFFFFFFFFL) * 10000 + (m2 >>> 32);
        return m3;
    }

    private void handleFloatingPoint(
        byte[] buffer,
        int startIdx,
        boolean negative,
        long intDigits,
        int pos,
        String fieldName,
        JsonDocumentHandler handler
    ) {
        int digitsStartIdx = negative ? startIdx + 1 : startIdx;
        long digits = intDigits;
        long exponent = 0;
        int digitCountEnd = pos;

        if (buffer[pos] == '.') {
            pos++;
            int fracStart = pos;
            byte ch = buffer[pos];
            while (ch >= '0' && ch <= '9') {
                digits = digits * 10 + (ch - '0');
                ch = buffer[++pos];
            }
            if (pos == fracStart) {
                throwInvalidNumber(buffer, startIdx, "Decimal point not followed by a digit");
            }
            exponent = fracStart - pos;
            digitCountEnd = pos;
        }

        if (buffer[pos] == 'e' || buffer[pos] == 'E') {
            pos++;
            boolean expNeg = false;
            if (buffer[pos] == '-') {
                expNeg = true;
                pos++;
            } else if (buffer[pos] == '+') {
                pos++;
            }
            int expStart = pos;
            long exp = 0;
            byte ch = buffer[pos];
            while (ch >= '0' && ch <= '9') {
                if (exp < MAX_EXPONENT_ACCUMULATOR) {
                    exp = exp * 10 + (ch - '0');
                }
                ch = buffer[++pos];
            }
            if (pos == expStart) {
                throwInvalidNumber(buffer, startIdx, "Exponent indicator not followed by a digit");
            }
            exponent += expNeg ? -exp : exp;
        }
        checkTerminator(buffer, startIdx, buffer[pos]);

        int digitCount = digitCountEnd - digitsStartIdx;
        double val = doubleParser.parse(buffer, startIdx, negative, digitsStartIdx, digitCount, digits, exponent);

        int len = pos - startIdx;
        float fval = (float) val;
        boolean fitsFloat = (double) fval == val;
        handler.doubleField(fieldName, val, fitsFloat, buffer, startIdx, len);
    }

    private void handleArrayNumber(byte[] buffer, int idx, JsonDocumentHandler handler) {
        boolean negative = buffer[idx] == '-';
        int pos = negative ? idx + 1 : idx;

        if (pos > buffer.length - 8) {
            // See the identical guard in handleNumber above.
            handleArrayNumberNearBufferEnd(buffer, idx, pos, negative, handler);
            return;
        }

        // Same 1-2 digit fast path as handleNumber above, sharing its single up-front 8-byte
        // load; see the comment there.
        long word = (long) LONG_LE.get(buffer, pos);
        long t = word - 0x3030303030303030L;
        long mask = nonDigitBytes(t);

        if ((mask & 0xFFL) == 0) { // byte 0 (c0) is a digit, as it must be for a valid number
            if ((mask & 0xFF00L) != 0) { // byte 1 (c1) is not a digit
                byte c1 = (byte) (word >>> 8);
                if (isNumberContinuation(c1) == false) {
                    checkTerminator(buffer, idx, c1);
                    long val = t & 0xFFL;
                    handler.arrayElemLong(negative ? -val : val, true);
                    return;
                }
            } else if ((mask & 0xFF0000L) != 0) { // c1 is a digit, byte 2 (c2) is not
                byte c2 = (byte) (word >>> 16);
                if (isNumberContinuation(c2) == false) {
                    if ((t & 0xFFL) == 0) { // c0's digit, reused from t
                        throwLeadingZero(buffer, idx);
                    }
                    checkTerminator(buffer, idx, c2);
                    long val = (t & 0xFFL) * 10L + ((t >>> 8) & 0xFFL);
                    handler.arrayElemLong(negative ? -val : val, true);
                    return;
                }
            }
        }

        // General path, kept inline here (not factored into a helper) to help the JIT make
        // better inlining decisions - see the design note on handleNumber's equivalent above.
        long digits = 0;
        int digitStart = pos;
        int firstDigit = (int) (t & 0xFFL); // c0's digit value, already sitting in t

        if (mask == 0) {
            digits = parse8Digits(t);
            pos += 8;
            int loopBound = buffer.length - 8;
            while (pos <= loopBound) {
                long word2 = (long) LONG_LE.get(buffer, pos);
                long t2 = word2 - 0x3030303030303030L;
                if (nonDigitBytes(t2) != 0) {
                    break;
                }
                digits = digits * 100_000_000L + parse8Digits(t2);
                pos += 8;
            }
        }

        byte ch = buffer[pos];
        while (ch >= '0' && ch <= '9') {
            digits = digits * 10 + (ch - '0');
            ch = buffer[++pos];
        }

        int digitCount = pos - digitStart;
        checkHasIntegerDigits(buffer, idx, digitCount);
        checkNoLeadingZero(buffer, idx, firstDigit, digitCount);

        if (ch == '.' || ch == 'e' || ch == 'E') {
            handleArrayFloatingPoint(buffer, idx, negative, digits, pos, digitStart, handler);
            return;
        }
        checkTerminator(buffer, idx, ch);

        if (digitCount >= 19) {
            handleArrayLargeNumber(buffer, idx, pos, negative, handler, digits, digitCount);
            return;
        }

        long val = negative ? -digits : digits;
        handler.arrayElemLong(val, val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE);
    }

    /** Safe fallback used only when {@code pos} is too close to the end of {@code buffer}; see {@link #handleNumberNearBufferEnd}. */
    private void handleArrayNumberNearBufferEnd(byte[] buffer, int idx, int pos, boolean negative, JsonDocumentHandler handler) {
        long digits = 0;
        int digitStart = pos;
        int loopBound = buffer.length - 8;
        while (pos <= loopBound) {
            long word = (long) LONG_LE.get(buffer, pos);
            long t = word - 0x3030303030303030L;
            if (nonDigitBytes(t) != 0) {
                break;
            }
            digits = digits * 100_000_000L + parse8Digits(t);
            pos += 8;
        }

        byte ch = buffer[pos];
        while (ch >= '0' && ch <= '9') {
            digits = digits * 10 + (ch - '0');
            ch = buffer[++pos];
        }

        int digitCount = pos - digitStart;
        checkHasIntegerDigits(buffer, idx, digitCount);
        checkNoLeadingZero(buffer, idx, buffer[digitStart] - '0', digitCount);

        if (ch == '.' || ch == 'e' || ch == 'E') {
            handleArrayFloatingPoint(buffer, idx, negative, digits, pos, digitStart, handler);
            return;
        }
        checkTerminator(buffer, idx, ch);

        if (digitCount >= 19) {
            handleArrayLargeNumber(buffer, idx, pos, negative, handler, digits, digitCount);
            return;
        }

        long val = negative ? -digits : digits;
        handler.arrayElemLong(val, val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE);
    }

    private void handleArrayFloatingPoint(
        byte[] buffer,
        int idx,
        boolean negative,
        long intDigits,
        int pos,
        int digitStart,
        JsonDocumentHandler handler
    ) {
        long digits = intDigits;
        long exponent = 0;
        int digitCountEnd = pos;

        if (buffer[pos] == '.') {
            pos++;
            int fracStart = pos;
            byte ch = buffer[pos];
            while (ch >= '0' && ch <= '9') {
                digits = digits * 10 + (ch - '0');
                ch = buffer[++pos];
            }
            if (pos == fracStart) {
                throwInvalidNumber(buffer, idx, "Decimal point not followed by a digit");
            }
            exponent = fracStart - pos;
            digitCountEnd = pos;
        }

        if (buffer[pos] == 'e' || buffer[pos] == 'E') {
            pos++;
            boolean expNeg = false;
            if (buffer[pos] == '-') {
                expNeg = true;
                pos++;
            } else if (buffer[pos] == '+') {
                pos++;
            }
            int expStart = pos;
            long exp = 0;
            byte ch = buffer[pos];
            while (ch >= '0' && ch <= '9') {
                if (exp < MAX_EXPONENT_ACCUMULATOR) {
                    exp = exp * 10 + (ch - '0');
                }
                ch = buffer[++pos];
            }
            if (pos == expStart) {
                throwInvalidNumber(buffer, idx, "Exponent indicator not followed by a digit");
            }
            exponent += expNeg ? -exp : exp;
        }
        checkTerminator(buffer, idx, buffer[pos]);

        int digitCount = digitCountEnd - digitStart;
        double val = doubleParser.parse(buffer, idx, negative, digitStart, digitCount, digits, exponent);
        float fval = (float) val;
        handler.arrayElemDouble(val, (double) fval == val);
    }

    /**
     * Reached only for {@code digitCount >= 19}: a 19-digit value may still fit in a signed
     * long (the common case), but could also overflow it (either because it has 20+ digits, or
     * because it has exactly 19 but exceeds {@code Long.MAX_VALUE}/{@code Long.MIN_VALUE}), in
     * which case it's re-parsed as a {@link BigInteger}.
     */
    private void handleArrayLargeNumber(
        byte[] buffer,
        int idx,
        int pos,
        boolean negative,
        JsonDocumentHandler handler,
        long digits,
        int digitCount
    ) {
        if (digitCount > 19 || (negative ? digits == Long.MIN_VALUE ? false : digits < 0 : digits < 0)) {
            int len = pos - idx;
            BigInteger bigVal = new BigInteger(new String(buffer, idx, len, java.nio.charset.StandardCharsets.US_ASCII));
            handler.arrayElemBigInteger(bigVal, buffer, idx, len);
            return;
        }
        long val = negative ? -digits : digits;
        handler.arrayElemLong(val, val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE);
    }

    // ------------------------------------------------------------------
    // Field name resolution
    // ------------------------------------------------------------------

    private static final long QUOTE_XOR = 0x2222222222222222L;
    private static final long BACKSLASH_XOR = 0x5C5C5C5C5C5C5C5CL;
    private static final long LO_BITS = 0x0101010101010101L;
    private static final long HI_BITS = 0x8080808080808080L;
    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /**
     * Resolves the object key whose opening quote is at {@code quoteIdx}, from {@link #namePredictor}
     * if it anticipates the key, otherwise by scan, hash and table lookup.
     */
    private String resolveFieldName(byte[] buffer, int quoteIdx) {
        String predicted = namePredictor.predict(buffer, quoteIdx + 1);
        if (predicted != null) {
            return predicted;
        }
        return resolveFieldNameUncached(buffer, quoteIdx);
    }

    /**
     * Hands a name just resolved from the plain bytes {@code buffer[start, start + len)} to the predictor.
     * Names with escapes never get here, so what is remembered is always exactly the bytes in the buffer.
     */
    private String remember(String name, byte[] buffer, int start, int len) {
        namePredictor.learn(name, buffer, start, len);
        return name;
    }

    private String resolveFieldNameUncached(byte[] buffer, int quoteIdx) {
        int start = quoteIdx + 1;
        int pos = start;
        int loopBound = buffer.length - 8;

        if (pos <= loopBound) {
            long word = (long) LONG_LE.get(buffer, pos);
            long xq = word ^ QUOTE_XOR;
            long xb = word ^ BACKSLASH_XOR;
            long qh = (xq - LO_BITS) & ~xq & HI_BITS;
            long bh = (xb - LO_BITS) & ~xb & HI_BITS;

            if ((qh | bh) != 0) {
                if (bh != 0 && (qh == 0 || (Long.numberOfTrailingZeros(bh) <= Long.numberOfTrailingZeros(qh)))) {
                    return resolveEscapedFieldName(buffer, quoteIdx, start);
                }
                int len = Long.numberOfTrailingZeros(qh) >>> 3;
                int h = FieldNameHash.hashWord(word, len);
                long pfx = FieldNameHash.maskWord(word, len);
                String s = nameCache.lookup(buffer, start, len, h, pfx);
                return remember(s != null ? s : nameCache.insert(buffer, start, len, h), buffer, start, len);
            }
            pos = start + 8;
            while (pos <= loopBound) {
                word = (long) LONG_LE.get(buffer, pos);
                xq = word ^ QUOTE_XOR;
                xb = word ^ BACKSLASH_XOR;
                qh = (xq - LO_BITS) & ~xq & HI_BITS;
                bh = (xb - LO_BITS) & ~xb & HI_BITS;

                if ((qh | bh) != 0) {
                    if (bh != 0 && (qh == 0 || (Long.numberOfTrailingZeros(bh) <= Long.numberOfTrailingZeros(qh)))) {
                        return resolveEscapedFieldName(buffer, quoteIdx, start);
                    }
                    int len = (pos - start) + (Long.numberOfTrailingZeros(qh) >>> 3);
                    int h = FieldNameHash.hashName(buffer, start, len);
                    String s = nameCache.lookup(buffer, start, len, h);
                    return remember(s != null ? s : nameCache.insert(buffer, start, len, h), buffer, start, len);
                }
                pos += 8;
            }
        }
        return resolveFieldNameScalar(buffer, quoteIdx, start, pos);
    }

    /** Handles field names containing backslash escapes. */
    private String resolveEscapedFieldName(byte[] buffer, int quoteIdx, int start) {
        int end = start;
        while (buffer[end] != '"') {
            if (buffer[end] == '\\') end += 2;
            else end++;
        }
        int parsed = stringParser.parseFieldName(buffer, quoteIdx, ensureStringBuf(end - start));
        int h = FieldNameHash.hashName(stringBuf, 0, parsed);
        String s = nameCache.lookup(stringBuf, 0, parsed, h);
        return s != null ? s : nameCache.insert(stringBuf, 0, parsed, h);
    }

    /** Byte-at-a-time fallback when the field name is near the end of the buffer. */
    private String resolveFieldNameScalar(byte[] buffer, int quoteIdx, int start, int pos) {
        while (true) {
            byte b = buffer[pos];
            if (b == '"') {
                int len = pos - start;
                int h = FieldNameHash.hashName(buffer, start, len);
                String s = nameCache.lookup(buffer, start, len, h);
                return remember(s != null ? s : nameCache.insert(buffer, start, len, h), buffer, start, len);
            }
            if (b == '\\') {
                return resolveEscapedFieldName(buffer, quoteIdx, start);
            }
            pos++;
        }
    }

    // ------------------------------------------------------------------
    // String helpers
    // ------------------------------------------------------------------

    /**
     * Wraps the string value opening at {@code valIdx} without reading it. {@code nextStructural} is the index of
     * the structural character after the string (the {@code ,}, {@code }} or {@code ]} following the closing quote), so
     * {@code nextStructural - valIdx - 2} bounds its raw and therefore its unescaped length.
     */
    private static Utf8Value rawString(byte[] buffer, int valIdx, int nextStructural) {
        int maxLength = nextStructural - valIdx - 2;
        if (maxLength < 0) {
            // nextStructural is the sentinel after the document's window, which points before the string: the document ends
            // inside it, and its closing quote is in a later document of the batch stage 1 ran over.
            // We reject it before a handler that copies the value is given a negative bound.
            throw new JsonParsingException("Unexpected end of document");
        }
        return new RawJsonUtf8Value(buffer, valIdx, maxLength);
    }

    private static int scalarStringLength(byte[] buffer, int start) {
        int i = start;
        while (buffer[i] != '"') {
            if (buffer[i] == '\\') i += 2;
            else i++;
        }
        return i - start;
    }

    /**
     * A scratch buffer for unescaping values whose consumer copies the bytes out before the next call.
     */
    private byte[] ensureStringBuf(int minLen) {
        if (stringBuf.length < minLen + SimdJsonSupport.DESTINATION_PADDING) {
            stringBuf = new byte[minLen + SimdJsonSupport.DESTINATION_PADDING];
        }
        return stringBuf;
    }

    // ------------------------------------------------------------------
    // Atom validation
    // ------------------------------------------------------------------

    private static void validateTrue(byte[] buffer, int idx) {
        if (buffer[idx] != 't' || buffer[idx + 1] != 'r' || buffer[idx + 2] != 'u' || buffer[idx + 3] != 'e') {
            throw new JsonParsingException("Invalid value at " + idx + ". Expected 'true'.");
        }
        checkAtomTerminator(buffer[idx + 4], idx, "true");
    }

    private static void validateFalse(byte[] buffer, int idx) {
        if (buffer[idx] != 'f' || buffer[idx + 1] != 'a' || buffer[idx + 2] != 'l' || buffer[idx + 3] != 's' || buffer[idx + 4] != 'e') {
            throw new JsonParsingException("Invalid value at " + idx + ". Expected 'false'.");
        }
        checkAtomTerminator(buffer[idx + 5], idx, "false");
    }

    private static void validateNull(byte[] buffer, int idx) {
        if (buffer[idx] != 'n' || buffer[idx + 1] != 'u' || buffer[idx + 2] != 'l' || buffer[idx + 3] != 'l') {
            throw new JsonParsingException("Invalid value at " + idx + ". Expected 'null'.");
        }
        checkAtomTerminator(buffer[idx + 4], idx, "null");
    }

    private static void checkAtomTerminator(byte terminator, int idx, String atom) {
        if (isStructuralOrWhitespace(terminator) == false) {
            throwUnexpectedByte(terminator, "Invalid value at " + idx + ". Expected '" + atom + "'.");
        }
    }
}
