/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene;

import org.apache.lucene.util.Version;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.apache.lucene.util.automaton.Transition;
import org.elasticsearch.core.PathUtils;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.zip.GZIPOutputStream;

/**
 * Records how Lucene 10 reads regexps that use the complement operator {@code ~}, which Lucene 11 removed, into
 * {@link #RESOURCE}. {@link RegexpComplementTests#testMatchesLucene10} checks {@link RegexpComplement} against it.
 * Lucene 10 is the only reference for the operator, so this only runs on Lucene 10, with the Lucene 10 core jar and
 * the Elasticsearch core library (built by {@code ./gradlew :libs:core:jar}) on the classpath:
 *
 * <pre>
 * java -cp lucene-core-10.5.2.jar:libs/core/build/distributions/elasticsearch-core-&lt;version&gt;.jar \
 *   server/src/test/java/org/elasticsearch/common/lucene/RegexpComplementLucene10Data.java \
 *   server/src/test/resources/org/elasticsearch/common/lucene/regexp-complement-lucene10.jsonl.gz
 * </pre>
 *
 * The output is the same for the same seed. Each line is a JSON object for one (pattern, syntax flags, match flags)
 * case: {@code p} the pattern, {@code s} the syntax flags (with {@link #COMPLEMENT} where the operator is on),
 * {@code m} the match flags, {@code r} the result ({@code ok}, {@code invalid} for an IllegalArgumentException,
 * {@code too_complex} for a TooComplexToDeterminizeException), for {@code invalid} the message {@code e}, and for
 * {@code ok} the inputs {@code in} and, per input, {@code 1} in {@code out} if it matched or {@code 0}. The first line
 * holds metadata.
 * <p>
 * The cases are patterns picked by hand (docs examples, built-in role and system index patterns, {@code ~} next to every
 * kind of item, {@code ~} inside literal text, precedence, where character classes end, build order, error messages,
 * malformed patterns), patterns either side of the determinize
 * work limit, and random patterns from the grammar, under several syntax flag sets with and without case-insensitive
 * matching. Inputs are strings each pattern accepts, strings the pattern without its complements accepts, and random
 * strings.
 */
public final class RegexpComplementLucene10Data {

    static final String RESOURCE = "regexp-complement-lucene10.jsonl.gz";

    /** Lucene 10 {@code RegExp.DEPRECATED_COMPLEMENT}, the bit {@link RegexpComplement#COMPLEMENT} keeps. */
    static final int COMPLEMENT = 0x10000;

    private static final long DEFAULT_SEED = 162974L;
    private static final int DEFAULT_RANDOM_PATTERNS = 3000;

    /** Syntax flag sets: what Elasticsearch passes for all flags, realistic subsets, and sets with the operator off. */
    private static final int[] SYNTAX_FLAG_SETS = {
        RegExp.ALL | COMPLEMENT,
        RegExp.ALL,
        COMPLEMENT,
        RegExp.INTERSECTION | COMPLEMENT,
        RegExp.INTERSECTION | RegExp.ANYSTRING | RegExp.EMPTY | COMPLEMENT,
        RegExp.INTERVAL | COMPLEMENT,
        RegExp.AUTOMATON | COMPLEMENT,
        RegExp.NONE };

    private static final int[] MATCH_FLAG_SETS = { 0, RegExp.CASE_INSENSITIVE };

    /** Characters random inputs are drawn from: plain, upper case, syntax characters and non-ASCII. */
    private static final int[] INPUT_ALPHABET = "abcABC~()\"<>[]&|@#.-_12 é".codePoints().toArray();
    /** A code point outside the Basic Multilingual Plane, two UTF-16 chars: MUSICAL SYMBOL G CLEF. */
    private static final int SUPPLEMENTARY = 0x1D11E;
    private static final int MAX_INPUT_LENGTH = 7;

    private final Random random;
    private final BufferedWriter out;

    private RegexpComplementLucene10Data(long seed, BufferedWriter out) {
        this.random = new Random(seed);
        this.out = out;
    }

    public static void main(String[] args) throws IOException {
        if (Version.LATEST.major != 10) {
            throw new IllegalStateException("must run on Lucene 10, the reference for the ~ operator, but runs on " + Version.LATEST);
        }
        long seed = args.length > 1 ? Long.parseLong(args[1]) : DEFAULT_SEED;
        int randomPatterns = args.length > 2 ? Integer.parseInt(args[2]) : DEFAULT_RANDOM_PATTERNS;
        try (
            BufferedWriter out = new BufferedWriter(
                new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(PathUtils.get(args[0]))), StandardCharsets.UTF_8)
            )
        ) {
            out.write(
                String.format(
                    Locale.ROOT,
                    "{\"meta\":{\"lucene\":\"%s\",\"seed\":%d,\"randomPatterns\":%d,\"complementFlag\":%d}}\n",
                    Version.LATEST,
                    seed,
                    randomPatterns,
                    COMPLEMENT
                )
            );
            RegexpComplementLucene10Data data = new RegexpComplementLucene10Data(seed, out);
            data.handPicked();
            data.nearTheLimit();
            for (int i = 0; i < randomPatterns; i++) {
                String pattern = data.randomPattern();
                data.record(pattern, RegExp.ALL | COMPLEMENT, 0);
                for (int j = 0; j < 2; j++) {
                    data.record(
                        pattern,
                        SYNTAX_FLAG_SETS[data.random.nextInt(SYNTAX_FLAG_SETS.length)],
                        MATCH_FLAG_SETS[data.random.nextInt(MATCH_FLAG_SETS.length)]
                    );
                }
            }
        }
    }

    private void handPicked() throws IOException {
        String supplementary = new String(Character.toChars(SUPPLEMENTARY));
        String[] patterns = {
            // docs examples (regexp-syntax.md)
            "a~bc",
            "@&~(abc.+)",
            // built-in system index patterns, after SystemIndexDescriptor.patternToRegex
            "\\.fleet-actions~(-results.*)",
            "\\.kibana_~(change_history.*)",
            "\\.workflows~(-events.*|-execution-data-stream-logs.*|-executions.*|-step-executions.*)",
            "\\.context-engine-~(session-memory.*|session-events.*)",
            // built-in roles and the _xpack user (regexes inside /.../)
            "~(([.]|ilm-history-).*)",
            "metrics-.*&~(metrics-endpoint\\.metadata_current_default.*)",
            "@&~(\\.security.*)&~(\\.async-search.*)",
            // ~ before each kind of item
            "~a",
            "~ab",
            "a~b",
            "~\\~",
            "~\\.",
            "~.",
            "~@",
            "~#",
            "~[ab]",
            "~[^ab]",
            "~[a-c]x",
            "~\"ab\"",
            "~\"a~(b\"",
            "~<1-3>",
            "~<x>",
            "~(ab)",
            "~(a|b)c",
            "~~a",
            "~~(ab)",
            "~(~(a))",
            "~é",
            "~\\d",
            "~\\w+x",
            "~\\S",
            "\\d~\\s",
            "~[\\d~]",
            "~[^\\w]",
            "~\\q",
            "~[\\q]",
            "~\\\\",
            "~" + supplementary,
            "x~" + supplementary + "y",
            // precedence with repeats, union and intersection
            "~a*",
            "~a+b",
            "~a?",
            "~a{2}",
            "~a{1,3}b",
            "~(ab)*",
            "a|~b",
            "~a|b",
            "~a&b.*",
            "(~a)&(~b)",
            // ~ inside literal text stays a plain character
            "\"~(x)\"y",
            "\"a~b\"",
            "[~]a",
            "[a~]b",
            "[^~]",
            "\\~(a)",
            "a\\~b",
            // quotes, classes and parentheses inside the operand
            "~(\"a)b\")c",
            "~([)]a)",
            "~(a\\)b)",
            "~(\"(\")",
            // malformed
            "~",
            "a~",
            "~)",
            "~(",
            "~(a",
            "(~a",
            "~*",
            "~|a",
            "~&a",
            "~[",
            "~\"a",
            "~<1-",
            // case-insensitive matching
            "~(abc)",
            "A~bC",
            "~[a-c]",
            "~[^A]x",
            // where a character class ends: ']' first is a member, '-' at either end, an escaped ']' as a range end
            "~[]a]b",
            "~[^]a]b",
            "~[a-]",
            "~[a-]]b",
            "~[-a]b",
            "~[a-\\]]b",
            "~[c-a]b",
            "~[ac-a]b",
            // a backslash in quoted text is a plain character
            "~\"\\\"b",
            // repeat errors, one of which only shows once the whole pattern is read
            "~a{,2}",
            "~a{3,1}",
            "~(a{3,1})",
            "~a{99999999999}",
            // build order: an unknown name and a too-complex complement, each first; and errors after a too-complex one
            "<x>~(.*a.{13})",
            "~(.*a.{13})<x>",
            "~(.*a.{13})a{3,1}",
            "~(.*a.{13})[",
            // error positions: inside an operand, after a complement, and in <...>
            "~(a)<a-b>",
            "abc~d<1-2-3>",
            "~(<a-b>)",
            "~a<x-1>",
            "~a<1->",
            "~a\\q", };
        for (String pattern : patterns) {
            for (int syntaxFlags : SYNTAX_FLAG_SETS) {
                for (int matchFlags : MATCH_FLAG_SETS) {
                    record(pattern, syntaxFlags, matchFlags);
                }
            }
        }
    }

    /** Patterns whose complement needs more or less determinize work, either side of Lucene's fixed limit. */
    private void nearTheLimit() throws IOException {
        for (int k = 0; k <= 14; k++) {
            record("~(.*a.{" + k + "})", RegExp.ALL | COMPLEMENT, 0);
            record("~(.*a.{" + k + "})", RegExp.ALL | COMPLEMENT, RegExp.CASE_INSENSITIVE);
            record("x~(.*[ab].{" + k + "})y", RegExp.ALL | COMPLEMENT, 0);
        }
    }

    private String randomPattern() {
        String pattern = union(3);
        if (random.nextInt(25) == 0 && pattern.length() > 1) {
            // sometimes cut it short, to record patterns Lucene refuses
            pattern = pattern.substring(0, 1 + random.nextInt(pattern.length() - 1));
        }
        return pattern;
    }

    private String union(int depth) {
        StringBuilder sb = new StringBuilder(intersection(depth));
        while (random.nextInt(6) == 0) {
            sb.append('|').append(intersection(depth));
        }
        return sb.toString();
    }

    private String intersection(int depth) {
        StringBuilder sb = new StringBuilder(concat(depth));
        while (random.nextInt(7) == 0) {
            sb.append('&').append(concat(depth));
        }
        return sb.toString();
    }

    private String concat(int depth) {
        StringBuilder sb = new StringBuilder();
        int n = 1 + random.nextInt(4);
        for (int i = 0; i < n; i++) {
            sb.append(repeat(depth));
        }
        return sb.toString();
    }

    private String repeat(int depth) {
        String item = complement(depth);
        if (random.nextInt(5) != 0) {
            return item;
        }
        return item + switch (random.nextInt(6)) {
            case 0 -> "*";
            case 1 -> "+";
            case 2 -> "?";
            case 3 -> "{" + random.nextInt(3) + "}";
            case 4 -> "{" + random.nextInt(2) + "," + (2 + random.nextInt(2)) + "}";
            case 5 -> "{1,}";
            default -> throw new AssertionError("unreachable");
        };
    }

    private String complement(int depth) {
        // ~ is the point of this data, so it is common, and sometimes doubled
        int tildes = random.nextInt(3) == 0 ? (random.nextInt(6) == 0 ? 2 : 1) : 0;
        return "~".repeat(tildes) + item(depth);
    }

    private String item(int depth) {
        return switch (random.nextInt(depth > 0 ? 16 : 13)) {
            case 0, 1, 2 -> String.valueOf((char) ('a' + random.nextInt(3)));
            case 3 -> random.nextBoolean() ? "A" : "é";
            case 4 -> new String(Character.toChars(SUPPLEMENTARY));
            // escaped syntax characters, predefined classes such as \d, and \q, which Lucene refuses
            case 5 -> "\\" + "~.\"()[]<>&|@#*\\dDwWsSq".charAt(random.nextInt(22));
            case 6 -> ".";
            case 7 -> random.nextBoolean() ? "@" : "#";
            case 8 -> randomClass();
            case 9 -> "\"" + randomQuoted() + "\"";
            case 10 -> "<" + random.nextInt(3) + "-" + (2 + random.nextInt(3)) + ">";
            case 11 -> random.nextInt(4) == 0 ? "<x>" : String.valueOf((char) ('a' + random.nextInt(3)));
            case 12 -> "-";
            case 13, 14, 15 -> "(" + union(depth - 1) + ")";
            default -> throw new AssertionError("unreachable");
        };
    }

    private String randomClass() {
        StringBuilder sb = new StringBuilder("[");
        if (random.nextInt(3) == 0) {
            sb.append('^');
        }
        int n = 1 + random.nextInt(3);
        for (int i = 0; i < n; i++) {
            switch (random.nextInt(6)) {
                case 0 -> sb.append("a-c");
                case 1 -> sb.append('~');
                case 2 -> sb.append("()");
                case 3 -> sb.append("\\]");
                case 4 -> sb.append((char) ('a' + random.nextInt(3)));
                case 5 -> sb.append('\\').append("dWsq".charAt(random.nextInt(4)));
                default -> throw new AssertionError("unreachable");
            }
        }
        return sb.append(']').toString();
    }

    private String randomQuoted() {
        String chars = "ab~()<>[]&|@#.";
        StringBuilder sb = new StringBuilder();
        int n = random.nextInt(4);
        for (int i = 0; i < n; i++) {
            sb.append(chars.charAt(random.nextInt(chars.length())));
        }
        return sb.toString();
    }

    private void record(String pattern, int syntaxFlags, int matchFlags) throws IOException {
        Automaton automaton;
        try {
            automaton = new RegExp(pattern, syntaxFlags, matchFlags).toAutomaton();
        } catch (TooComplexToDeterminizeException e) {
            writeCase(pattern, syntaxFlags, matchFlags, "too_complex", null, List.of(), null);
            return;
        } catch (IllegalArgumentException e) {
            writeCase(pattern, syntaxFlags, matchFlags, "invalid", String.valueOf(e.getMessage()), List.of(), null);
            return;
        }
        List<String> inputs = inputsFor(pattern, syntaxFlags, matchFlags, automaton);
        BitSet matched = new BitSet();
        for (int i = 0; i < inputs.size(); i++) {
            if (accepts(automaton, inputs.get(i))) {
                matched.set(i);
            }
        }
        writeCase(pattern, syntaxFlags, matchFlags, "ok", null, inputs, matched);
    }

    /**
     * Strings the pattern accepts, strings the pattern without its complements accepts (which the complemented pattern
     * usually refuses), the pattern text itself, and random strings.
     */
    private List<String> inputsFor(String pattern, int syntaxFlags, int matchFlags, Automaton automaton) {
        Set<String> inputs = new LinkedHashSet<>();
        inputs.add("");
        inputs.add(pattern);
        walks(automaton, inputs);
        if (pattern.indexOf('~') >= 0) {
            try {
                walks(new RegExp(pattern.replace("~", ""), syntaxFlags, matchFlags).toAutomaton(), inputs);
            } catch (RuntimeException e) {
                // the pattern without ~ may not be valid; the other inputs still cover the case
            }
        }
        for (int i = 0; i < 8; i++) {
            StringBuilder sb = new StringBuilder();
            int n = random.nextInt(MAX_INPUT_LENGTH + 1);
            for (int j = 0; j < n; j++) {
                sb.appendCodePoint(random.nextInt(20) == 0 ? SUPPLEMENTARY : INPUT_ALPHABET[random.nextInt(INPUT_ALPHABET.length)]);
            }
            inputs.add(sb.toString());
        }
        return new ArrayList<>(inputs);
    }

    /** Random walks from the initial state that end on an accepting state: strings the automaton accepts. */
    private void walks(Automaton automaton, Set<String> into) {
        if (automaton.getNumStates() == 0) {
            return;
        }
        Automaton live = Operations.removeDeadStates(automaton);
        if (live.getNumStates() == 0) {
            return;
        }
        Transition t = new Transition();
        for (int w = 0; w < 6; w++) {
            StringBuilder sb = new StringBuilder();
            int state = 0;
            for (int step = 0; step <= MAX_INPUT_LENGTH; step++) {
                int numTransitions = live.getNumTransitions(state);
                if (live.isAccept(state) && (numTransitions == 0 || random.nextInt(3) == 0)) {
                    into.add(sb.toString());
                    break;
                }
                if (numTransitions == 0) {
                    break;
                }
                live.getTransition(state, random.nextInt(numTransitions), t);
                sb.appendCodePoint(pickCodePoint(t.min, t.max));
                state = t.dest;
            }
        }
    }

    /** A code point in [min, max], preferring the ends and readable characters, never a surrogate or a control. */
    private int pickCodePoint(int min, int max) {
        if (min == max) {
            return min;
        }
        List<Integer> candidates = new ArrayList<>();
        candidates.add(min);
        candidates.add(max);
        for (int cp : INPUT_ALPHABET) {
            if (cp >= min && cp <= max) {
                candidates.add(cp);
            }
        }
        if (SUPPLEMENTARY >= min && SUPPLEMENTARY <= max) {
            candidates.add(SUPPLEMENTARY);
        }
        int cp = candidates.get(random.nextInt(candidates.size()));
        if (cp >= 0xD800 && cp <= 0xDFFF || cp < 0x20) {
            for (int c : candidates) {
                if (c >= 0x20 && (c < 0xD800 || c > 0xDFFF)) {
                    return c;
                }
            }
            return 'a' >= min && 'a' <= max ? 'a' : Math.max(min, 0x20);
        }
        return cp;
    }

    /**
     * Whether the automaton accepts the string, by tracking the set of current states code point by code point. Lucene
     * automata have no epsilon transitions, so this needs no determinizing, which a complemented pattern may not allow.
     */
    static boolean accepts(Automaton automaton, String s) {
        if (automaton.getNumStates() == 0) {
            return false;
        }
        BitSet current = new BitSet();
        current.set(0);
        Transition t = new Transition();
        for (int i = 0; i < s.length();) {
            int cp = s.codePointAt(i);
            i += Character.charCount(cp);
            BitSet next = new BitSet();
            for (int state = current.nextSetBit(0); state >= 0; state = current.nextSetBit(state + 1)) {
                int n = automaton.getNumTransitions(state);
                for (int k = 0; k < n; k++) {
                    automaton.getTransition(state, k, t);
                    if (cp >= t.min && cp <= t.max) {
                        next.set(t.dest);
                    }
                }
            }
            if (next.isEmpty()) {
                return false;
            }
            current = next;
        }
        for (int state = current.nextSetBit(0); state >= 0; state = current.nextSetBit(state + 1)) {
            if (automaton.isAccept(state)) {
                return true;
            }
        }
        return false;
    }

    private void writeCase(
        String pattern,
        int syntaxFlags,
        int matchFlags,
        String result,
        String error,
        List<String> inputs,
        BitSet matched
    ) throws IOException {
        StringBuilder sb = new StringBuilder("{\"p\":");
        json(sb, pattern);
        sb.append(",\"s\":").append(syntaxFlags).append(",\"m\":").append(matchFlags).append(",\"r\":\"").append(result).append('"');
        if (error != null) {
            sb.append(",\"e\":");
            json(sb, error);
        }
        if (matched != null) {
            sb.append(",\"in\":[");
            for (int i = 0; i < inputs.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                json(sb, inputs.get(i));
            }
            sb.append("],\"out\":\"");
            for (int i = 0; i < inputs.size(); i++) {
                sb.append(matched.get(i) ? '1' : '0');
            }
            sb.append('"');
        }
        out.write(sb.append("}\n").toString());
    }

    /** A JSON string with everything outside printable ASCII escaped, so the data is plain ASCII. */
    private static void json(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\').append(c);
            } else if (c < 0x20 || c > 0x7e) {
                sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
            } else {
                sb.append(c);
            }
        }
        sb.append('"');
    }
}
