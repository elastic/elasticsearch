/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BytesRefArrayVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Byte-scan fast path for {@link Replace}, for regexes of the shape
 * {@code ^prefix(?opt-prefix)*([^C]+)C.*$} with replacement {@code litPrefix$1litSuffix}: a fixed
 * (possibly-optional) literal prefix, one capture up to the first occurrence of a single-byte
 * delimiter, and anything after. {@code REPLACE(Referer, "^https?://(?:www\.)?([^/]+)/.*$", "$1")}
 * (extract URL host) is a common pattern of this shape.
 * <p>
 * {@link #extract} detects the shape at plan time (when {@code regex} and {@code newStr} are both
 * constant) and compiles it into an {@link Idiom}; {@link Replace#toEvaluator} passes it to
 * {@link ReplaceConstantOrdinalEvaluator}, which calls {@link #process} in place of the regex engine
 * when detection succeeds -- once per row, or once per dictionary entry for ordinal-encoded input.
 * {@link #process} executes the idiom with a hand-written byte scan that never converts to
 * {@link String} or invokes the regex engine on the common path -- see that method for why this
 * matters.
 */
final class ReplaceCaptureUntilDelimiter {
    private ReplaceCaptureUntilDelimiter() {}

    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /**
     * Compiled fast-path plan produced by {@link #extract}. {@code originalPattern}/{@code
     * originalNewStr} are kept only for the rare per-row fallback to the real regex engine, documented
     * on {@link #process}. {@code minCaptureStart} is the total length of the required prefix literals, so the
     * earliest byte at which any combination of the optional prefix segments can start the capture.
     */
    record Idiom(
        PrefixPart[] prefix,
        byte delimiter,
        int minCaptureStart,
        byte[] replacementPrefix,
        byte[] replacementSuffix,
        boolean tailDotAll,
        Pattern originalPattern,
        BytesRef originalNewStr
    ) {
        /**
         * One segment of the literal prefix walk: a run of literal UTF-8 bytes, required or optional. A literal of
         * at most eight bytes also carries {@code bits} (its bytes as a little-endian long) and {@code mask} (all
         * ones over those bytes), so that {@link #matchesAt} can test it with one eight-byte load instead of a byte
         * loop. A longer literal has a zero {@code mask} and is compared bytewise.
         */
        record PrefixPart(byte[] literal, boolean optional, long bits, long mask) {
            PrefixPart(byte[] literal, boolean optional) {
                this(literal, optional, bitsOf(literal), maskOf(literal));
            }

            private static long bitsOf(byte[] literal) {
                if (literal.length > Long.BYTES) {
                    return 0;
                }
                long bits = 0;
                for (int i = 0; i < literal.length; i++) {
                    bits |= (literal[i] & 0xFFL) << (8 * i);
                }
                return bits;
            }

            private static long maskOf(byte[] literal) {
                if (literal.length == 0 || literal.length > Long.BYTES) {
                    return 0;
                }
                return literal.length == Long.BYTES ? -1L : (1L << (8 * literal.length)) - 1;
            }

            /**
             * Whether {@code b[off + pos, off + pos + literal.length)} equals the literal. The caller has checked
             * that those bytes are within the row.
             */
            boolean matchesAt(byte[] b, int off, int pos) {
                int start = off + pos;
                if (mask != 0 && start + Long.BYTES <= b.length) {
                    // Bytes past the literal are in the array but not in the row (or not in the literal): masked off.
                    return (((long) LONG_LE.get(b, start) ^ bits) & mask) == 0;
                }
                for (int k = 0; k < literal.length; k++) {
                    if (b[start + k] != literal[k]) {
                        return false;
                    }
                }
                return true;
            }
        }
    }

    // Bounds the per-row backtrack search (2^n combinations) in process to a handful of attempts;
    // real-world prefixes (e.g. "s?", "(?:www\.)?") have at most 1-2.
    private static final int MAX_OPTIONAL_PREFIX_PARTS = 4;

    /** The only inline flag group modeled: it makes {@code .} match line terminators, like {@link Pattern#DOTALL}. */
    private static final String INLINE_DOTALL = "(?s)";
    // Tail wildcards equivalent to ".*" under DOTALL regardless of flags: a class and its complement match any code point.
    private static final String ANY_CHAR_STAR = "[\\s\\S]*";
    private static final String ANY_CHAR_STAR_REVERSED = "[\\S\\s]*";

    /**
     * Detects the {@link Idiom} shape in a constant {@code regex}/{@code newStr} pair, or returns
     * {@code null} if it doesn't fit. Conservative by design, mirroring {@link Replace#extractLiteralPrefix}:
     * bails on anything that would make the byte-scan's behavior diverge from the actual regex engine,
     * rather than trying to approximate it.
     */
    static Idiom extract(Pattern pattern, BytesRef newStrRef) {
        int flags = pattern.flags();
        int disqualifying = Pattern.MULTILINE | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.COMMENTS | Pattern.CANON_EQ
            | Pattern.LITERAL | Pattern.UNIX_LINES;
        if ((flags & disqualifying) != 0) {
            return null;
        }
        // Pattern#flags() reflects an inline (?s) only on newer JDKs, so also look for it in the source below.
        boolean dotAll = (flags & Pattern.DOTALL) != 0;

        final String regex = pattern.pattern();
        final int n = regex.length();
        if (n == 0) {
            return null;
        }

        int i = 0;
        if (regex.startsWith(INLINE_DOTALL, i)) {
            dotAll = true; // "(?s)^..." -- an unscoped leading flag applies to the whole pattern.
            i += INLINE_DOTALL.length();
        }
        if (i < n && regex.charAt(i) == '^') {
            i++;
        } else if (regex.startsWith("\\A", i)) {
            i += 2;
        } else {
            return null;
        }
        if (regex.startsWith(INLINE_DOTALL, i)) {
            dotAll = true; // "^(?s)..." -- applies to everything after it, which includes the tail wildcard.
            i += INLINE_DOTALL.length();
        }
        if (Replace.containsUnquotedAlternation(regex, i)) {
            return null;
        }

        final List<Idiom.PrefixPart> parts = new ArrayList<>();
        final StringBuilder run = new StringBuilder();
        int lastAtomStart = -1;

        while (i < n) {
            char c = regex.charAt(i);

            // (?:literal)? -- a whole literal chunk that is optional as one unit (or required, if no
            // trailing '?', e.g. "(?:foo)bar" is just "foobar").
            if (regex.startsWith("(?:", i)) {
                int close = matchingParen(regex, i + 2);
                if (close < 0) {
                    return null;
                }
                byte[] body = parsePureLiteral(regex, i + 3, close);
                if (body == null) {
                    return null;
                }
                if (run.length() > 0) {
                    parts.add(new Idiom.PrefixPart(run.toString().getBytes(UTF_8), false));
                    run.setLength(0);
                    lastAtomStart = -1;
                }
                i = close + 1;
                boolean optional = i < n && regex.charAt(i) == '?';
                if (optional) {
                    i++;
                }
                parts.add(new Idiom.PrefixPart(body, optional));
                continue;
            }

            // Our target capturing group -- flush the pending literal run and hand off.
            if (c == '(') {
                if (run.length() > 0) {
                    parts.add(new Idiom.PrefixPart(run.toString().getBytes(UTF_8), false));
                }
                return finishCaptureGroup(pattern, regex, i, n, parts, dotAll, newStrRef);
            }

            // \Q...\E literal section; a trailing quantifier (handled below) drops only its last codepoint.
            if (c == '\\' && i + 1 < n && regex.charAt(i + 1) == 'Q') {
                int end = regex.indexOf("\\E", i + 2);
                int quoteEnd = (end < 0) ? n : end;
                if (quoteEnd > i + 2) {
                    int chunkStart = run.length();
                    run.append(regex, i + 2, quoteEnd);
                    lastAtomStart = run.offsetByCodePoints(run.length(), -1);
                    if (lastAtomStart < chunkStart) {
                        lastAtomStart = chunkStart;
                    }
                }
                if (end < 0) {
                    return null; // unterminated \Q...\E with no capture group after it -- not our shape.
                }
                i = end + 2;
                continue;
            }

            if (c == '\\') {
                if (i + 1 >= n || Replace.isEscapedLiteral(regex.charAt(i + 1)) == false) {
                    return null; // backreferences, \w/\d/\s/\b/\A/\z/\Z, etc. -- not our shape.
                }
                lastAtomStart = run.length();
                run.append(regex.charAt(i + 1));
                i += 2;
                continue;
            }

            // Trailing '?' on the immediately-preceding single atom: split it off as its own optional part.
            if (c == '?') {
                if (lastAtomStart < 0) {
                    return null;
                }
                if (lastAtomStart > 0) {
                    parts.add(new Idiom.PrefixPart(run.substring(0, lastAtomStart).getBytes(UTF_8), false));
                }
                parts.add(new Idiom.PrefixPart(run.substring(lastAtomStart).getBytes(UTF_8), true));
                run.setLength(0);
                lastAtomStart = -1;
                i++;
                continue;
            }

            // Repeat quantifiers and any other meta construct: not modeled by this idiom, bail.
            if (c == '*' || c == '{' || c == '+' || Replace.isRegexMeta(c)) {
                return null;
            }

            // Plain literal code point (possibly a surrogate pair).
            lastAtomStart = run.length();
            if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(regex.charAt(i + 1))) {
                run.append(c).append(regex.charAt(i + 1));
                i += 2;
            } else {
                run.append(c);
                i++;
            }
        }
        return null; // ran off the end of the pattern without finding a capturing group.
    }

    /**
     * Index of the {@code )} matching the {@code (} at {@code from - 1} (i.e. {@code from} is the index
     * right after {@code "(?:"}), or -1 if unterminated. Skips escapes and {@code \Q...\E} sections so it
     * doesn't mistake an escaped/quoted paren for a real one.
     */
    static int matchingParen(String regex, int from) {
        int depth = 1;
        int n = regex.length();
        int i = from;
        while (i < n) {
            char c = regex.charAt(i);
            if (c == '\\' && i + 1 < n) {
                if (regex.charAt(i + 1) == 'Q') {
                    int end = regex.indexOf("\\E", i + 2);
                    i = (end < 0) ? n : end + 2;
                    continue;
                }
                i += 2;
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
            i++;
        }
        return -1;
    }

    /**
     * UTF-8 bytes of {@code regex[from, to)} if it's entirely literal (plain chars, escaped meta chars,
     * {@code \Q...\E} content), or {@code null} if it contains anything else (nested groups, classes,
     * quantifiers, alternation, ...) or is empty.
     */
    static byte[] parsePureLiteral(String regex, int from, int to) {
        StringBuilder out = new StringBuilder();
        int i = from;
        while (i < to) {
            char c = regex.charAt(i);
            if (c == '\\' && i + 1 < to && regex.charAt(i + 1) == 'Q') {
                int end = regex.indexOf("\\E", i + 2);
                int quoteEnd = (end < 0 || end > to) ? to : end;
                out.append(regex, i + 2, quoteEnd);
                i = (end < 0 || end > to) ? to : end + 2;
                continue;
            }
            if (c == '\\') {
                if (i + 1 >= to || Replace.isEscapedLiteral(regex.charAt(i + 1)) == false) {
                    return null;
                }
                out.append(regex.charAt(i + 1));
                i += 2;
                continue;
            }
            if (Replace.isRegexMeta(c)) {
                return null;
            }
            out.append(c);
            i++;
        }
        if (out.isEmpty()) {
            return null;
        }
        return out.toString().getBytes(UTF_8);
    }

    /**
     * Parses {@code ([^C]+)C.*$?} starting at the {@code (} found at index {@code i}, and pairs it with
     * a {@code prefix$1suffix}-shaped {@code newStrRef}, to complete an {@link Idiom}. Returns
     * {@code null} if anything doesn't match this exact shape.
     */
    private static Idiom finishCaptureGroup(
        Pattern pattern,
        String regex,
        int i,
        int n,
        List<Idiom.PrefixPart> parts,
        boolean dotAllSoFar,
        BytesRef newStrRef
    ) {
        boolean dotAll = dotAllSoFar;
        // Must be the pattern's ONLY capturing group, so `$1` in the replacement is unambiguous and no
        // other group affects matching.
        if (pattern.matcher("").groupCount() != 1) {
            return null;
        }
        // Reject "(?" variants (non-capturing was already handled above; named groups, lookarounds, etc.
        // are not our shape).
        if (i + 1 < n && regex.charAt(i + 1) == '?') {
            return null;
        }
        i++; // consume '('

        if (i + 1 >= n || regex.charAt(i) != '[' || regex.charAt(i + 1) != '^') {
            return null;
        }
        i += 2;

        int delimiterCp;
        if (i < n && regex.charAt(i) == '\\') {
            if (i + 1 >= n || Replace.isEscapedLiteral(regex.charAt(i + 1)) == false) {
                return null;
            }
            delimiterCp = regex.charAt(i + 1);
            i += 2;
        } else if (i < n && Replace.isRegexMeta(regex.charAt(i)) == false) {
            delimiterCp = regex.charAt(i);
            i++;
        } else {
            return null;
        }
        if (delimiterCp > 0x7F) {
            return null; // the byte scan only supports a single-byte (ASCII) delimiter.
        }
        if (i >= n || regex.charAt(i) != ']') {
            return null; // more than one char in the negated class -- not our shape.
        }
        i++;

        if (i >= n || regex.charAt(i) != '+') {
            return null;
        }
        i++;
        if (i < n && regex.charAt(i) == '?') {
            i++; // lazy `+?` converges to the same single valid split point as greedy `+` here.
        }
        if (i >= n || regex.charAt(i) != ')') {
            return null;
        }
        i++; // consume ')'

        // The literal delimiter must repeat immediately after the group, and be the SAME character:
        // that's what guarantees "first occurrence of C" is the unique valid split point.
        int litCp;
        int afterLit;
        if (i < n && regex.charAt(i) == '\\') {
            if (i + 1 >= n || Replace.isEscapedLiteral(regex.charAt(i + 1)) == false) {
                return null;
            }
            litCp = regex.charAt(i + 1);
            afterLit = i + 2;
        } else if (i < n && Replace.isRegexMeta(regex.charAt(i)) == false) {
            litCp = regex.charAt(i);
            afterLit = i + 1;
        } else {
            return null;
        }
        if (litCp != delimiterCp) {
            return null;
        }
        i = afterLit;

        if (regex.startsWith(".*", i)) {
            i += 2;
        } else if (regex.startsWith(ANY_CHAR_STAR, i) || regex.startsWith(ANY_CHAR_STAR_REVERSED, i)) {
            dotAll = true; // [\s\S]* crosses line terminators exactly like .* under DOTALL.
            i += ANY_CHAR_STAR.length();
        } else {
            return null;
        }

        if (i < n && regex.charAt(i) == '$') {
            // Tail anchoring doesn't otherwise affect process() -- see the identical hasLineTerminator
            // check there for why -- so it's not tracked on Idiom, just consumed here as valid syntax.
            i++;
        }
        if (i != n) {
            return null; // trailing content after the tail wildcard -- not our shape.
        }

        int numOptional = 0;
        for (Idiom.PrefixPart p : parts) {
            if (p.optional()) {
                numOptional++;
            }
        }
        if (numOptional > MAX_OPTIONAL_PREFIX_PARTS) {
            return null;
        }

        byte[][] replacementParts = extractLiteralReplacementParts(newStrRef);
        if (replacementParts == null) {
            return null;
        }

        int minCaptureStart = 0;
        for (Idiom.PrefixPart p : parts) {
            if (p.optional() == false) {
                minCaptureStart += p.literal().length;
            }
        }

        return new Idiom(
            parts.toArray(new Idiom.PrefixPart[0]),
            (byte) delimiterCp,
            minCaptureStart,
            replacementParts[0],
            replacementParts[1],
            dotAll,
            pattern,
            newStrRef
        );
    }

    /**
     * Splits a replacement string into {@code [literalPrefixBytes, literalSuffixBytes]} if it has the
     * exact shape {@code literal + "$1" + literal} (one group reference, no other {@code $} or
     * backslash escapes), or returns {@code null} otherwise.
     */
    static byte[][] extractLiteralReplacementParts(BytesRef newStrRef) {
        String s = newStrRef.utf8ToString();
        if (s.indexOf('\\') >= 0) {
            return null; // avoid re-implementing Matcher.appendReplacement's backslash-escaping rules.
        }
        int dollarIdx = s.indexOf('$');
        if (dollarIdx < 0 || dollarIdx + 1 >= s.length() || s.charAt(dollarIdx + 1) != '1') {
            return null;
        }
        if (dollarIdx + 2 < s.length() && Character.isDigit(s.charAt(dollarIdx + 2))) {
            return null; // e.g. "$10" -- Matcher's max-munch group parsing wouldn't mean group 1 alone.
        }
        if (s.indexOf('$', dollarIdx + 2) >= 0) {
            return null; // more than one group reference.
        }
        String prefix = s.substring(0, dollarIdx);
        String suffix = s.substring(dollarIdx + 2);
        return new byte[][] { prefix.getBytes(UTF_8), suffix.getBytes(UTF_8) };
    }

    /**
     * Hand-written byte scan equivalent to {@link Replace#process(BytesRef, Pattern, byte[], BytesRef)}
     * for regexes matching {@link Idiom}'s shape. Walks {@code str}'s raw UTF-8 bytes directly, never
     * converting to {@link String} or counting codepoints -- safe because every literal compared against
     * is itself a complete UTF-8 byte sequence (same reasoning as {@link Replace#startsWith}).
     * <p>
     * The common case is a single greedy pass over the prefix segments, consuming each optional segment
     * only if present -- matching Java regex's first (most-greedy) attempt at a {@code ?} quantifier,
     * with no combinatorial branching. Only if that pass leaves an empty capture (an optional segment
     * consumed right up to the delimiter, e.g. {@code "www./x"} against {@code (?:www\.)?([^/]+)/}) does
     * {@link #processWithBacktracking} take over, trying all 2^n combinations of the optional segments
     * (bounded by {@link #MAX_OPTIONAL_PREFIX_PARTS}), most-greedy-first, to match Java regex's own order.
     * <p>
     * Without {@link Pattern#DOTALL}, this assumes {@code .*} runs through to the true end of input,
     * which holds unless the remainder contains a line terminator anywhere -- even a trailing one, and
     * even without a trailing {@code $} (see {@link #hasLineTerminator}). That's checked per row; on the
     * rare hit, this defers to the real regex engine via {@code idiom.originalPattern()}/
     * {@code idiom.originalNewStr()} rather than risk an incorrect result.
     */
    static BytesRef process(BytesRef str, Idiom idiom) {
        return process(str, idiom, false);
    }

    /**
     * As {@link #process(BytesRef, Idiom)}, but with {@code noLineTerminators} the caller vouches that {@code str}
     * contains no line terminator at all, typically because {@link #provablyHasNoLineTerminators} proved it for
     * the whole page {@code str} came from. That lets this skip the per-row {@link #hasLineTerminator} scan, which
     * is the single most expensive step for short rows: its trip count varies with the row length, so it
     * mispredicts, and it re-reads bytes that one pass over the page can clear for all rows at once.
     */
    static BytesRef process(BytesRef str, Idiom idiom, boolean noLineTerminators) {
        if (str == null) {
            return null;
        }
        // Mostly inlined so the JIT sees one flat method for the hot path. processWithBacktracking,
        // hasLineTerminator, and Replace.safeReplace are rare enough that call overhead doesn't matter.
        byte[] b = str.bytes;
        int off = str.offset;
        int len = str.length;
        Idiom.PrefixPart[] parts = idiom.prefix();

        int pos = 0;
        boolean anyOptionalTaken = false;
        for (int pi = 0; pi < parts.length; pi++) {
            Idiom.PrefixPart part = parts[pi];
            int litLen = part.literal().length;
            boolean present = pos + litLen <= len && part.matchesAt(b, off, pos);
            if (present) {
                pos += litLen;
                if (part.optional()) {
                    anyOptionalTaken = true;
                }
            } else if (part.optional() == false) {
                if (anyOptionalTaken) {
                    // A taken optional segment may have greedily consumed bytes this required literal
                    // needed; re-check every combination instead of assuming a real mismatch.
                    return processWithBacktracking(str, idiom, parts, b, off, len);
                }
                return str; // no optional segment taken yet, so this position is the only one reachable.
            }
        }

        int captureStart = pos;
        byte delimiter = idiom.delimiter();
        int delimIdx = -1;
        for (int j = captureStart; j < len; j++) {
            if (b[off + j] == delimiter) {
                delimIdx = j;
                break;
            }
        }
        if (delimIdx <= captureStart) {
            // No delimiter at or after the greedy capture start. Whatever combination of the optional segments
            // matches, its capture starts at or after minCaptureStart and needs a delimiter byte past that start,
            // so if there is none anywhere past minCaptureStart there is no match at all. A row such as
            // "http://host" with no path is common, and trying every combination of the optional segments for it
            // is wasted work.
            if (delimIdx < 0 && findDelimiter(b, off, captureStart, idiom.minCaptureStart() + 1, idiom.delimiter()) < 0) {
                return str;
            }
            // Otherwise [^C]+ needs >=1 char and the greedy pass consumed an optional segment right up to the
            // delimiter (rare) -- fall back to trying every prefix combination.
            return processWithBacktracking(str, idiom, parts, b, off, len);
        }

        if (idiom.tailDotAll() == false && noLineTerminators == false && hasLineTerminator(b, off, delimIdx + 1, len)) {
            // A line terminator anywhere in the remainder disqualifies the fast path (see
            // hasLineTerminator's javadoc) -- defer to the real regex engine for this row.
            return Replace.safeReplace(str, idiom.originalPattern(), idiom.originalNewStr());
        }

        byte[] pre = idiom.replacementPrefix();
        byte[] suf = idiom.replacementSuffix();
        int captureLen = delimIdx - captureStart;
        if (pre.length == 0 && suf.length == 0) {
            return new BytesRef(b, off + captureStart, captureLen);
        }
        byte[] out = new byte[pre.length + captureLen + suf.length];
        System.arraycopy(pre, 0, out, 0, pre.length);
        System.arraycopy(b, off + captureStart, out, pre.length, captureLen);
        System.arraycopy(suf, 0, out, pre.length + captureLen, suf.length);
        return new BytesRef(out);
    }

    /**
     * Rare fallback from {@link #process}: brute-forces all 2^n combinations of the optional prefix
     * segments, most-greedy-first (mask bits ordered MSB-to-LSB in encounter order), so the first
     * success found is the same one Java regex's backtracking would find.
     */
    private static BytesRef processWithBacktracking(BytesRef str, Idiom idiom, Idiom.PrefixPart[] parts, byte[] b, int off, int len) {
        int numOptional = 0;
        for (Idiom.PrefixPart part : parts) {
            if (part.optional()) {
                numOptional++;
            }
        }
        for (int mask = (1 << numOptional) - 1; mask >= 0; mask--) {
            int pos = 0;
            int bit = numOptional - 1;
            boolean ok = true;
            for (Idiom.PrefixPart part : parts) {
                byte[] lit = part.literal();
                if (part.optional()) {
                    boolean take = ((mask >> bit) & 1) != 0;
                    bit--;
                    if (take == false) {
                        continue; // regex backtrack: this '?' matched zero occurrences.
                    }
                }
                if (literalMatches(b, off, pos, len, lit) == false) {
                    ok = false;
                    break;
                }
                pos += lit.length;
            }
            if (ok == false) {
                continue;
            }
            int captureStart = pos;
            int delimIdx = findDelimiter(b, off, len, captureStart, idiom.delimiter());
            if (delimIdx > captureStart) {
                return finishCaptureMatch(str, idiom, b, off, len, captureStart, delimIdx);
            }
        }
        return str; // no combination matched: REPLACE returns the input unchanged (no regex match).
    }

    /**
     * Whether {@code lit} occurs at {@code b[off+pos, off+pos+lit.length)}. A manual loop rather than
     * {@link java.util.Arrays#equals(byte[], int, int, byte[], int, int)}: {@code lit} is always tiny (a
     * handful of bytes), so the call/setup overhead of the general-purpose (possibly-vectorized) library
     * method outweighs just comparing the bytes directly here.
     */
    private static boolean literalMatches(byte[] b, int off, int pos, int len, byte[] lit) {
        if (pos + lit.length > len) {
            return false;
        }
        for (int k = 0; k < lit.length; k++) {
            if (b[off + pos + k] != lit[k]) {
                return false;
            }
        }
        return true;
    }

    private static int findDelimiter(byte[] b, int off, int len, int from, byte delimiter) {
        for (int j = from; j < len; j++) {
            if (b[off + j] == delimiter) {
                return j;
            }
        }
        return -1;
    }

    private static BytesRef finishCaptureMatch(BytesRef str, Idiom idiom, byte[] b, int off, int len, int captureStart, int delimIdx) {
        // See the identical check in process() -- applies even without a trailing $, see there for why.
        if (idiom.tailDotAll() == false && hasLineTerminator(b, off, delimIdx + 1, len)) {
            return Replace.safeReplace(str, idiom.originalPattern(), idiom.originalNewStr());
        }
        return buildCaptureReplacement(idiom, b, off, captureStart, delimIdx);
    }

    private static BytesRef buildCaptureReplacement(Idiom idiom, byte[] b, int off, int captureStart, int captureEnd) {
        byte[] pre = idiom.replacementPrefix();
        byte[] suf = idiom.replacementSuffix();
        int captureLen = captureEnd - captureStart;
        if (pre.length == 0 && suf.length == 0) {
            return new BytesRef(b, off + captureStart, captureLen);
        }
        byte[] out = new byte[pre.length + captureLen + suf.length];
        System.arraycopy(pre, 0, out, 0, pre.length);
        System.arraycopy(b, off + captureStart, out, pre.length, captureLen);
        System.arraycopy(suf, 0, out, pre.length + captureLen, suf.length);
        return new BytesRef(out);
    }

    // Lead bytes for the UTF-8 encodings of Pattern's default line terminators.
    private static final byte LT_NL = '\n';
    private static final byte LT_CR = '\r';
    private static final byte LT_C2 = (byte) 0xC2; // U+0085 NEL
    private static final byte LT_E2 = (byte) 0xE2; // U+2028 / U+2029

    /**
     * Whether {@code block} is proven to have no line terminator in any value, so {@link #process} can skip its
     * per-row check. {@code false} means "unknown", not "present": only {@link BytesRefArrayVector}s can be
     * proven, and a lead byte too close to a page end to be confirmed also counts as unknown.
     */
    static boolean provablyHasNoLineTerminators(BytesRefBlock block) {
        BytesRefVector vector = block.asVector();
        if (vector instanceof BytesRefArrayVector arrayVector) {
            return arrayVector.anyBackingRun(ReplaceCaptureUntilDelimiter::runMayHaveLineTerminator) == false;
        }
        return false;
    }

    /**
     * Whether {@code b[off, off+len)} contains a line terminator, or ends in a lead byte that the next run might
     * complete into one. Unlike {@link #hasLineTerminator} this can't see past the end of the run, so it errs on
     * the side of {@code true}.
     */
    static boolean runMayHaveLineTerminator(byte[] b, int off, int len) {
        int j = 0;
        while (j < len) {
            int idx = ESVectorUtil.indexOfLineTerminatorLeadByte(b, off + j, len - j);
            if (idx < 0) {
                return false;
            }
            int candidate = j + idx;
            if (lineTerminatorLengthAt(b, off, candidate, len) > 0) {
                return true;
            }
            byte lead = b[off + candidate];
            int needed = lead == LT_C2 ? 2 : lead == LT_E2 ? 3 : 1;
            if (candidate + needed > len) {
                return true; // truncated by the end of the run; can't tell
            }
            j = candidate + 1;
        }
        return false;
    }

    /**
     * Whether {@code b[off+from, off+len)} contains a default-mode {@link Pattern} line terminator
     * ({@code \n}, {@code \r}, {@code \u0085}, {@code \u2028}, {@code \u2029}) anywhere, including as
     * the very last character(s).
     * <p>
     * Even a trailing terminator disqualifies the fast path: {@code $} (without
     * {@link Pattern#MULTILINE}) matches just before it, so {@code replaceAll} leaves it untouched in
     * the output, but this fast path's replacement-building always treats {@code .*$} as consuming
     * through the true end of input. Reproducing that edge case isn't worth the complexity for content
     * that essentially never contains raw newlines; deferring to the real regex engine is simpler and
     * still correct.
     * <p>
     * {@link ESVectorUtil#indexOfLineTerminatorLeadByte} vector-scans for a candidate lead byte; on a
     * false positive (e.g. an em-dash sharing 0xE2 with U+2028/U+2029), {@link #lineTerminatorLengthAt}
     * rejects it and the scan resumes just past it.
     */
    static boolean hasLineTerminator(byte[] b, int off, int from, int len) {
        int j = from;
        while (j < len) {
            int idx = ESVectorUtil.indexOfLineTerminatorLeadByte(b, off + j, len - j);
            if (idx < 0) {
                return false;
            }
            int candidate = j + idx;
            if (lineTerminatorLengthAt(b, off, candidate, len) > 0) {
                return true;
            }
            j = candidate + 1;
        }
        return false;
    }

    /** Length in bytes of a line terminator (see {@link #hasLineTerminator}) at index {@code j}, or 0. */
    static int lineTerminatorLengthAt(byte[] b, int off, int j, int len) {
        byte c = b[off + j];
        if (c == LT_NL || c == LT_CR) {
            return 1;
        }
        if (c == LT_C2 && j + 1 < len && b[off + j + 1] == (byte) 0x85) {
            return 2; // U+0085 NEL
        }
        if (c == LT_E2
            && j + 2 < len
            && b[off + j + 1] == (byte) 0x80
            && (b[off + j + 2] == (byte) 0xA8 || b[off + j + 2] == (byte) 0xA9)) {
            return 3; // U+2028 / U+2029
        }
        return 0;
    }
}
