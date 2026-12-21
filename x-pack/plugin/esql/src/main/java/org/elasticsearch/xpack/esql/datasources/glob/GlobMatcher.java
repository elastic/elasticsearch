/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * Matches object keys against a glob pattern.
 *
 * <p>The pattern is parsed once into segments and tokens and matched directly. It is deliberately NOT translated
 * into a Java regular expression, which is what the previous implementation did and where its defects came from:
 * writing in two languages at once let regex meaning leak through the seam. {@code &&} inside a class became Java's
 * set-intersection operator and silently matched nothing; {@code [[]} — the exact shape
 * {@code GlobExpander.escapeGlobMeta} emits to escape a literal bracket — failed to compile; {@code [[:digit:]]}
 * matched the characters of the class name rather than digits; and a leading {@code **} became an unanchored
 * {@code .*} that could stop halfway through a filename, so {@code **}{@code /events.csv} also matched
 * {@code old_events.csv}. Matching directly removes the seam, so none of those are representable.
 *
 * <p>It also removes a denial of service. Repeated {@code **} compiled to nested optional {@code .*} groups, which
 * backtrack exponentially in the number of globstars, and the cost also grows with the path. Ten globstars against
 * a twenty-five segment path took seconds; fifteen did not finish. Segment matching here is a memoised walk over
 * (pattern segment, path segment), so cost is bounded by their product.
 *
 * <p><b>The language.</b> ClickHouse is the reference — a pattern written for its s3 table function means the same
 * thing here — with two deliberate departures, both documented:
 * <ul>
 *   <li>character classes ({@code [abc]}, {@code [a-z]}, {@code [!abc]}) are supported; ClickHouse treats brackets
 *       as literals. Since {@code \} is a literal too, a one-character class is the only way to match a literal
 *       metacharacter, and Hadoop, Spark, git and bash all have classes.</li>
 *   <li>malformed patterns are rejected rather than silently reinterpreted.</li>
 * </ul>
 *
 * <p>Constructs: {@code *} (any run within one segment), {@code ?} (one character within one segment), {@code **}
 * (zero or more whole segments, only when it is a complete segment), {@code [...]} classes, {@code {a,b}}
 * alternation and {@code {N..M}} numeric ranges. {@code \} is a literal character, not an escape.
 */
final class GlobMatcher {

    private static final char PATH_SEP = StoragePath.PATH_SEPARATOR.charAt(0);
    private static final String DOUBLE_STAR = "**";

    /** Ceiling on one brace group, so a range such as {@code {1..1000000}} is refused rather than expanded. */
    private static final int MAX_BRACE_ALTERNATIVES = 1024;

    /** A parsed pattern segment: either the globstar, or the tokens of one name. */
    private record Segment(boolean globstar, List<Token> tokens) {}

    private sealed interface Token {}

    private record Literal(String text) implements Token {}

    /** {@code *} — any run of characters, never crossing a separator. */
    private record Star() implements Token {}

    /** {@code ?} — exactly one character, never a separator. */
    private record AnyChar() implements Token {}

    /**
     * A character class. {@code negated} additionally excludes the separator: a class is a single-character
     * construct and {@code *} does not cross a separator, so neither may a negated class — the previous
     * implementation let {@code x[!a]y} match {@code x/y}.
     */
    private record CharClass(boolean negated, String chars, char[] rangeLow, char[] rangeHigh) implements Token {
        boolean matches(char c) {
            // No separator check is needed: both the pattern and the path are split on '/' before a class is
            // consulted, so a class is only ever asked about a character from inside one segment. That split is
            // what keeps a negated class from spanning a segment, which the previous implementation allowed.
            boolean hit = chars.indexOf(c) >= 0;
            for (int i = 0; hit == false && i < rangeLow.length; i++) {
                hit = c >= rangeLow[i] && c <= rangeHigh[i];
            }
            return hit != negated;
        }
    }

    /** {@code {a,b}} — alternatives, each a token sequence in its own right. Not nestable. */
    private record Alternation(List<List<Token>> alternatives) implements Token {}

    private final String glob;
    private final List<Segment> segments;
    private final boolean recursive;

    GlobMatcher(String glob) {
        if (glob == null) {
            throw new IllegalArgumentException("glob pattern cannot be null");
        }
        this.glob = glob;
        this.segments = parse(glob);
        // A globstar obviously needs a recursive listing, but so does any glob spanning more than one segment: a
        // non-recursive listing returns only the immediate children of the prefix, so `*/*.parquet` would see the
        // directories and never the files inside them. Checking only for `**` meant a multi-segment glob without
        // one silently matched nothing.
        this.recursive = segments.size() > 1 || glob.contains(DOUBLE_STAR);
    }

    boolean matches(String relativePath) {
        if (relativePath == null) {
            return false;
        }
        List<String> path = split(relativePath);
        return matchSegments(0, 0, path, new Byte[segments.size() + 1][path.size() + 1]);
    }

    boolean needsRecursion() {
        return recursive;
    }

    /**
     * A directory segment proved non-empty; {@code literal} is non-null only when the segment
     * consists solely of literal characters and therefore matches one exact directory name.
     */
    record DirectorySegment(@Nullable String literal) {}

    /**
     * Returns one {@link DirectorySegment} per directory segment before the filename when this
     * glob has no {@code **} globstar segments and every directory segment is provably non-empty
     * (rejects bare {@code *}, {@code {a,}}, and empty {@code //}). Returns {@code null}
     * otherwise, or if the filename segment is a globstar.
     */
    @Nullable
    List<DirectorySegment> fixedNonEmptyDirectorySegments() {
        for (Segment segment : segments) {
            if (segment.globstar()) {
                return null;
            }
        }
        int dirCount = segments.size() - 1;
        if (dirCount < 0) {
            return null;
        }
        List<DirectorySegment> out = new ArrayList<>(dirCount);
        for (int i = 0; i < dirCount; i++) {
            List<Token> tokens = segments.get(i).tokens();
            if (tokensMatchNonEmpty(tokens) == false) {
                return null;
            }
            out.add(new DirectorySegment(exactLiteral(tokens)));
        }
        return out;
    }

    private static boolean tokensMatchNonEmpty(List<Token> tokens) {
        for (Token token : tokens) {
            boolean guaranteed = switch (token) {
                case Literal(String text) -> text.isEmpty() == false;
                case Star ignored -> false;
                case AnyChar ignored -> true;
                case CharClass ignored -> true;
                case Alternation(List<List<Token>> alternatives) -> {
                    if (alternatives.isEmpty()) {
                        yield false;
                    }
                    boolean allNonEmpty = true;
                    for (List<Token> alt : alternatives) {
                        if (tokensMatchNonEmpty(alt) == false) {
                            allNonEmpty = false;
                            break;
                        }
                    }
                    yield allNonEmpty;
                }
            };
            if (guaranteed) {
                return true;
            }
        }
        return false;
    }

    @Nullable
    private static String exactLiteral(List<Token> tokens) {
        StringBuilder sb = new StringBuilder();
        for (Token token : tokens) {
            if (token instanceof Literal(String text)) {
                sb.append(text);
            } else {
                return null;
            }
        }
        return sb.toString();
    }

    /**
     * Whether any key beneath {@code relativeDirectory} could match.
     * <p>
     * For a caller enumerating directories rather than keys. A directory excluded by the pattern at its own depth
     * holds nothing the pattern can match however deep it goes, so that caller can skip it instead of spending a
     * request on it. Conservative in the safe direction: a globstar makes every remaining depth possible, and a
     * {@code true} here is permission to look rather than a promise of a match.
     */
    boolean couldContainMatch(String relativeDirectory) {
        if (relativeDirectory == null || relativeDirectory.isEmpty()) {
            // The listing prefix itself, which every match sits under. Not a special case for the caller's
            // convenience: split("") yields one empty name, and a segment beginning with a literal cannot match it,
            // so without this the root answers that it contains nothing.
            return true;
        }
        List<String> path = split(relativeDirectory);
        int pi = 0;
        for (String name : path) {
            if (pi == segments.size()) {
                // The pattern ran out while the directory goes deeper, so nothing below it is addressable.
                return false;
            }
            Segment segment = segments.get(pi);
            if (segment.globstar()) {
                return true;
            }
            if (matchName(segment.tokens(), name) == false) {
                return false;
            }
            pi++;
        }
        return true;
    }

    /**
     * The literal prefix that every key matching beneath {@code relativeDirectory} (already stripped of the
     * listing root and any single trailing separator) must begin with immediately under that directory, or
     * {@code ""} if none can be guaranteed. Uses {@link #split(String)} so empty path segments advance depth
     * identically to {@link #couldContainMatch(String)}.
     */
    String literalPrefixForDirectory(String relativeDirectory) {
        if (relativeDirectory == null || relativeDirectory.isEmpty()) {
            return "";
        }
        return literalPrefixAtDepth(split(relativeDirectory).size());
    }

    /**
     * The literal prefix that every key matching beneath a directory at depth {@code dirDepth}
     * (measured in segments below the listing root) must begin with immediately under that directory,
     * or {@code ""} if none can be guaranteed.
     *
     * <p>For example, for {@code * /01*.csv}, a folder at depth 1 (e.g. {@code 2024}) gets {@code "01"}.
     * If any segment up to and including {@code dirDepth} is a {@code **}, the segment alignment is lost
     * and {@code ""} is returned. Returns the parser's existing literal token text without allocating.
     */
    String literalPrefixAtDepth(int dirDepth) {
        if (dirDepth < 0 || dirDepth >= segments.size()) {
            return "";
        }
        for (int i = 0; i <= dirDepth; i++) {
            if (segments.get(i).globstar()) {
                return "";
            }
        }
        List<Token> tokens = segments.get(dirDepth).tokens();
        return tokens.isEmpty() == false && tokens.get(0) instanceof Literal(String text) ? text : "";
    }

    String glob() {
        return glob;
    }

    @Override
    public String toString() {
        return "GlobMatcher[" + glob + "]";
    }

    /**
     * The concrete keys this pattern can only match, or {@code null} when it matches an open-ended set.
     *
     * <p>A pattern whose every token is a literal or an alternation of literals — {@code data/{a,b}.csv} — names a
     * finite list of keys, so the caller can probe each with {@code exists()} instead of listing a prefix that may
     * hold millions of objects. Anything containing {@code *}, {@code ?}, {@code **} or a character class cannot be
     * enumerated and must be listed.
     *
     * <p>This is answered from the parsed pattern rather than by re-scanning the characters. A separate scan was a
     * second opinion about what the pattern says, and it had to agree with this class by hand: the two could drift
     * and the only symptom would be the wrong strategy, silently. Deriving it here means one reader of the string.
     *
     * @param limit refuse to enumerate beyond this many keys, so a wide range degrades to listing rather than
     *              materialising a huge candidate list
     */
    List<String> enumerateKeys(int limit) {
        List<String> keys = new ArrayList<>();
        keys.add("");
        for (int i = 0; i < segments.size(); i++) {
            Segment segment = segments.get(i);
            if (segment.globstar()) {
                return null;
            }
            List<String> spellings = literalSpellings(segment.tokens());
            if (spellings == null) {
                return null;
            }
            if ((long) keys.size() * spellings.size() > limit) {
                return null;
            }
            List<String> next = new ArrayList<>(keys.size() * spellings.size());
            for (String prefix : keys) {
                for (String spelling : spellings) {
                    next.add(i == 0 ? spelling : prefix + PATH_SEP + spelling);
                }
            }
            keys = next;
        }
        return keys;
    }

    /**
     * True when leading literal or brace segments expand to more than one prefix before a wildcard
     * or globstar. Those shapes list by prefix fan-out, not one LIST page. A two-alternative brace
     * before a globstar or star is fan-out; a leading globstar or a hive {@code year=*} folder glob is not.
     */
    boolean enumeratesMultiplePrefixes() {
        List<String> keys = new ArrayList<>();
        keys.add("");
        for (Segment segment : segments) {
            if (segment.globstar()) {
                return keys.size() > 1;
            }
            List<String> spellings = literalSpellings(segment.tokens());
            if (spellings == null) {
                return keys.size() > 1;
            }
            if ((long) keys.size() * spellings.size() > 1) {
                return true;
            }
            List<String> next = new ArrayList<>(keys.size() * spellings.size());
            for (String prefix : keys) {
                for (String spelling : spellings) {
                    next.add(prefix.isEmpty() ? spelling : prefix + PATH_SEP + spelling);
                }
            }
            keys = next;
        }
        return false;
    }

    /** Every literal spelling one segment can take, or {@code null} if it holds a wildcard and so has infinitely many. */
    private static List<String> literalSpellings(List<Token> tokens) {
        List<String> spellings = new ArrayList<>();
        spellings.add("");
        for (Token token : tokens) {
            List<String> pieces;
            if (token instanceof Literal literal) {
                pieces = List.of(literal.text());
            } else if (token instanceof Alternation alternation) {
                pieces = new ArrayList<>(alternation.alternatives().size());
                for (List<Token> alternative : alternation.alternatives()) {
                    List<String> nested = literalSpellings(alternative);
                    if (nested == null) {
                        return null;
                    }
                    pieces.addAll(nested);
                }
            } else {
                return null;
            }
            List<String> next = new ArrayList<>(spellings.size() * pieces.size());
            for (String head : spellings) {
                for (String piece : pieces) {
                    next.add(head + piece);
                }
            }
            spellings = next;
        }
        return spellings;
    }

    private static List<String> split(String path) {
        List<String> out = new ArrayList<>();
        int start = 0;
        for (int i = 0; i <= path.length(); i++) {
            if (i == path.length() || path.charAt(i) == PATH_SEP) {
                out.add(path.substring(start, i));
                start = i + 1;
            }
        }
        return out;
    }

    /**
     * Memoised walk over (pattern segment, path segment). The globstar consumes zero or more path segments, and
     * memoising on the pair is what keeps that from becoming the exponential search the regex engine performed.
     */
    private boolean matchSegments(int pi, int si, List<String> path, Byte[][] memo) {
        Byte cached = memo[pi][si];
        if (cached != null) {
            return cached == 1;
        }
        boolean result;
        if (pi == segments.size()) {
            result = si == path.size();
        } else {
            Segment segment = segments.get(pi);
            if (segment.globstar()) {
                result = false;
                for (int k = si; k <= path.size() && result == false; k++) {
                    result = matchSegments(pi + 1, k, path, memo);
                }
            } else {
                result = si < path.size() && matchName(segment.tokens(), path.get(si)) && matchSegments(pi + 1, si + 1, path, memo);
            }
        }
        memo[pi][si] = (byte) (result ? 1 : 0);
        return result;
    }

    /** Matches one segment's tokens against one name, memoised on (token index, name offset). */
    private static boolean matchName(List<Token> tokens, String name) {
        return matchName(tokens, 0, name, 0, new Byte[tokens.size() + 1][name.length() + 1]);
    }

    /**
     * Matches one segment's tokens against one name from a given position.
     *
     * <p>Memoised on the same grid as {@link #matchSegments}, and for the same reason: several {@code *} tokens in
     * one segment each choose an end position, so a plain recursion re-explores the same (token, offset) pair
     * exponentially many times. {@code *a*a*a*a*a*a*a*a*z} against a sixty-character name of {@code a}s took the
     * better part of a minute unmemoised. Names are short but not bounded, and the pattern is user-supplied on a
     * path that runs once per listed object on the coordinator thread, so "short in practice" is not a bound.
     */
    private static boolean matchName(List<Token> tokens, int ti, String name, int ni, Byte[][] memo) {
        Byte cached = memo[ti][ni];
        if (cached != null) {
            return cached == 1;
        }
        boolean result;
        if (ti == tokens.size()) {
            result = ni == name.length();
        } else {
            Token token = tokens.get(ti);
            if (token instanceof Literal literal) {
                result = name.startsWith(literal.text(), ni) && matchName(tokens, ti + 1, name, ni + literal.text().length(), memo);
            } else if (token instanceof AnyChar) {
                result = ni < name.length() && matchName(tokens, ti + 1, name, ni + 1, memo);
            } else if (token instanceof CharClass charClass) {
                result = ni < name.length() && charClass.matches(name.charAt(ni)) && matchName(tokens, ti + 1, name, ni + 1, memo);
            } else if (token instanceof Star) {
                result = false;
                for (int k = ni; k <= name.length() && result == false; k++) {
                    result = matchName(tokens, ti + 1, name, k, memo);
                }
            } else {
                Alternation alternation = (Alternation) token;
                result = false;
                for (List<Token> alternative : alternation.alternatives()) {
                    BitSet ends = reachableEnds(alternative, 0, name, ni, new BitSet[alternative.size() + 1][name.length() + 1]);
                    for (int end = ends.nextSetBit(0); end >= 0 && result == false; end = ends.nextSetBit(end + 1)) {
                        result = matchName(tokens, ti + 1, name, end, memo);
                    }
                    if (result) {
                        break;
                    }
                }
            }
        }
        memo[ti][ni] = (byte) (result ? 1 : 0);
        return result;
    }

    /**
     * Every position one alternative could end at, so the tokens after the group can be tried from each. Memoised
     * for the same reason as {@link #matchName}: an alternative is itself a token sequence and can hold several
     * {@code *}. The returned set is shared with the cache, so callers must treat it as read-only.
     */
    private static BitSet reachableEnds(List<Token> tokens, int ti, String name, int ni, BitSet[][] memo) {
        BitSet cachedEnds = memo[ti][ni];
        if (cachedEnds != null) {
            return cachedEnds;
        }
        BitSet ends = new BitSet(name.length() + 1);
        if (ti == tokens.size()) {
            ends.set(ni);
            memo[ti][ni] = ends;
            return ends;
        }
        Token token = tokens.get(ti);
        if (token instanceof Literal literal) {
            if (name.startsWith(literal.text(), ni)) {
                ends.or(reachableEnds(tokens, ti + 1, name, ni + literal.text().length(), memo));
            }
        } else if (token instanceof AnyChar) {
            if (ni < name.length()) {
                ends.or(reachableEnds(tokens, ti + 1, name, ni + 1, memo));
            }
        } else if (token instanceof CharClass charClass) {
            if (ni < name.length() && charClass.matches(name.charAt(ni))) {
                ends.or(reachableEnds(tokens, ti + 1, name, ni + 1, memo));
            }
        } else if (token instanceof Star) {
            for (int k = ni; k <= name.length(); k++) {
                ends.or(reachableEnds(tokens, ti + 1, name, k, memo));
            }
        } else {
            // Unreachable while nested brace groups are refused at parse time. Kept total rather than open so a
            // future change surfaces as an error instead of an alternative that silently matches nothing.
            throw new IllegalStateException("unexpected token inside a brace alternative: " + token);
        }
        memo[ti][ni] = ends;
        return ends;
    }

    // -- parsing --

    private static List<Segment> parse(String glob) {
        List<Segment> out = new ArrayList<>();
        for (String raw : split(glob)) {
            out.add(DOUBLE_STAR.equals(raw) ? new Segment(true, List.of()) : new Segment(false, parseName(raw, glob)));
        }
        return out;
    }

    private static List<Token> parseName(String name, String whole) {
        List<Token> tokens = new ArrayList<>();
        StringBuilder literal = new StringBuilder();
        int i = 0;
        while (i < name.length()) {
            char c = name.charAt(i);
            if (c == '*' || c == '?' || c == '[' || c == '{') {
                if (literal.isEmpty() == false) {
                    tokens.add(new Literal(literal.toString()));
                    literal.setLength(0);
                }
            }
            switch (c) {
                case '*' -> {
                    // A run of stars inside a segment is a plain star: only a segment that is exactly `**` is the
                    // globstar. This follows ClickHouse's stated rule, that `**` is special only as a complete path
                    // component, rather than its behaviour — its legacy expansion lets a glued `a**` cross directory
                    // levels, which its own source comment describes as not being a globstar at all.
                    while (i < name.length() && name.charAt(i) == '*') {
                        i++;
                    }
                    tokens.add(new Star());
                }
                case '?' -> {
                    tokens.add(new AnyChar());
                    i++;
                }
                case '[' -> i = parseClass(name, i, tokens, whole);
                case '{' -> i = parseBraces(name, i, tokens, whole);
                default -> {
                    literal.append(c);
                    i++;
                }
            }
        }
        if (literal.isEmpty() == false) {
            tokens.add(new Literal(literal.toString()));
        }
        return tokens;
    }

    private static int parseClass(String name, int open, List<Token> tokens, String whole) {
        int i = open + 1;
        boolean negated = false;
        if (i < name.length() && (name.charAt(i) == '!' || name.charAt(i) == '^')) {
            negated = true;
            i++;
        }
        // POSIX syntax is an inner [:name:] inside the class, so the marker is "[:" here, not ":".
        if (name.startsWith("[:", i)) {
            throw new IllegalArgumentException(
                "Invalid glob pattern [" + whole + "]: POSIX character classes such as [[:digit:]] are not supported"
            );
        }
        StringBuilder chars = new StringBuilder();
        List<Character> low = new ArrayList<>();
        List<Character> high = new ArrayList<>();
        boolean first = true;
        while (i < name.length() && (name.charAt(i) != ']' || first)) {
            char c = name.charAt(i);
            first = false;
            if (i + 2 < name.length() && name.charAt(i + 1) == '-' && name.charAt(i + 2) != ']') {
                char hi = name.charAt(i + 2);
                if (c > hi) {
                    throw new IllegalArgumentException("Invalid glob pattern [" + whole + "]: reversed range [" + c + "-" + hi + "]");
                }
                low.add(c);
                high.add(hi);
                i += 3;
            } else {
                chars.append(c);
                i++;
            }
        }
        if (i >= name.length()) {
            // A class is a single-character construct, so it cannot hold or span a separator. Segments are split
            // on '/' before this runs, which means `a[/]b` arrives here as the unterminated segment `a[` — say so
            // rather than blaming a missing bracket the user can see is present.
            throw new IllegalArgumentException(
                "Invalid glob pattern ["
                    + whole
                    + "]: unterminated character class, missing ']' — note that a character class cannot contain "
                    + "or span a path separator"
            );
        }
        char[] lo = new char[low.size()];
        char[] hi = new char[high.size()];
        for (int k = 0; k < low.size(); k++) {
            lo[k] = low.get(k);
            hi[k] = high.get(k);
        }
        tokens.add(new CharClass(negated, chars.toString(), lo, hi));
        return i + 1;
    }

    private static int parseBraces(String name, int open, List<Token> tokens, String whole) {
        int close = name.indexOf('}', open + 1);
        if (close < 0) {
            throw new IllegalArgumentException("Invalid glob pattern [" + whole + "]: unterminated brace group, missing '}'");
        }
        String body = name.substring(open + 1, close);
        if (body.indexOf('{') >= 0) {
            throw new IllegalArgumentException("Invalid glob pattern [" + whole + "]: nested brace groups are not supported");
        }
        String[] spellings = BraceExpander.expandBraceContent(body, MAX_BRACE_ALTERNATIVES);
        if (spellings == null) {
            throw new IllegalArgumentException(
                // expandBraceContent declines for more than one reason: an over-wide range, but also endpoints
                // that are not parseable as numbers, such as one overflowing a long. Naming only the cap would be
                // the wrong message for those.
                "Invalid glob pattern ["
                    + whole
                    + "]: brace group ["
                    + body
                    + "] cannot be expanded; a numeric range needs parseable endpoints and at most "
                    + MAX_BRACE_ALTERNATIVES
                    + " alternatives"
            );
        }
        List<List<Token>> alternatives = new ArrayList<>(spellings.length);
        for (String spelling : spellings) {
            // Each alternative is itself a mini-glob: a metacharacter inside one used to leak into the emitted
            // regex, so `{a*,b}` matched the empty string and not `ax`.
            alternatives.add(parseName(spelling, whole));
        }
        tokens.add(new Alternation(alternatives));
        return close + 1;
    }
}
