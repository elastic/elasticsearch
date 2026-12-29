/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.lucene;

import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.AutomatonProvider;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Compiles a Lucene regexp that may use the complement operator {@code ~}. Lucene 11 removed it, but Elasticsearch
 * documents it in its regexp syntax and stored patterns still use it, so it keeps working as on Lucene 10, where
 * {@code RegExp.DEPRECATED_COMPLEMENT} enabled it. See <a href="https://github.com/elastic/elasticsearch/issues/162974">#162974</a>.
 * <p>
 * {@code ~X} matches every string that {@code X} does not match. It applies to the single item that follows it (a
 * character, an escape, {@code .}, {@code @}, {@code #}, a character class, a quoted string, a {@code <...>} expression,
 * a group or another {@code ~}), so {@code ~a*} is {@code (~a)*} and {@code ~foo} is {@code (~f)oo}.
 * <p>
 * Lucene still parses everything else. A first pass, which follows Lucene's grammar, replaces each {@code ~X} with a
 * named automaton {@code <name>}. Lucene then builds the pattern and asks for each name when its build reaches it, and
 * this class answers with the complement of {@code X}, built the same way. That keeps the work and the errors in the
 * order Lucene 10 had them. As on Lucene 10, the complement determinizes only {@code X}, with a fixed work limit of
 * {@link Operations#DEFAULT_DETERMINIZE_WORK_LIMIT}, so the same patterns are too complex here as on Lucene 10.
 */
public final class RegexpComplement {

    /**
     * Syntax flag that turns on the complement operator. It is the bit Lucene 10 used for {@code RegExp.DEPRECATED_COMPLEMENT},
     * so syntax flags sent by nodes on Lucene 10 keep their meaning. It is never passed to Lucene.
     */
    public static final int COMPLEMENT = 0x10000;

    /**
     * Every syntax flag with the complement operator on: what Elasticsearch passed for all syntax flags on Lucene 10, whose
     * {@link RegExp#ALL} did not include {@code RegExp.DEPRECATED_COMPLEMENT}.
     */
    public static final int ALL = RegExp.ALL | COMPLEMENT;

    /** Determinize work limit for each complement, fixed as on Lucene 10, where it was deliberately not configurable. */
    public static final int COMPLEMENT_DETERMINIZE_WORK_LIMIT = Operations.DEFAULT_DETERMINIZE_WORK_LIMIT;

    private RegexpComplement() {}

    /**
     * Builds the automaton for {@code pattern}, reading {@code ~} as complement when {@code syntaxFlags} has
     * {@link #COMPLEMENT}, and as a literal tilde otherwise.
     *
     * @param syntaxFlags Lucene {@link RegExp} syntax flags, optionally with {@link #COMPLEMENT}
     * @param matchFlags Lucene {@link RegExp} match flags, such as {@link RegExp#CASE_INSENSITIVE}
     * @throws IllegalArgumentException if the pattern is not valid or is too deeply nested
     * @throws TooComplexToDeterminizeException if a complement takes more than the fixed determinize work limit
     */
    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    public static Automaton toAutomaton(String pattern, int syntaxFlags, int matchFlags) {
        try {
            return parse(pattern, syntaxFlags, matchFlags).toAutomaton();
        } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
            // Both this class and Lucene's parser recurse on each nested item, and patterns can come from users, such as
            // role index patterns, so a deep pattern is a client error, not an Error that can stop the node
            throw new IllegalArgumentException("regexp is too deeply nested");
        }
    }

    /**
     * Parses {@code pattern} as {@link #toAutomaton} does, without building anything, for callers that build the automaton
     * themselves, such as {@link org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp}, which charges each step to a
     * circuit breaker. A pattern nested too deeply throws {@link StackOverflowError}, as Lucene's parser does.
     * {@link #toAutomaton} turns it into an {@link IllegalArgumentException}.
     *
     * @param syntaxFlags Lucene {@link RegExp} syntax flags, optionally with {@link #COMPLEMENT}
     * @param matchFlags Lucene {@link RegExp} match flags, such as {@link RegExp#CASE_INSENSITIVE}
     * @throws IllegalArgumentException if the pattern is not valid
     */
    public static Parsed parse(String pattern, int syntaxFlags, int matchFlags) {
        int luceneSyntaxFlags = syntaxFlags & ~COMPLEMENT;
        if (mayUseComplement(pattern, syntaxFlags) == false) {
            return new Parsed(new RegExp(pattern, luceneSyntaxFlags, matchFlags), Map.of());
        }
        return Parsed.of(pattern, luceneSyntaxFlags, matchFlags);
    }

    /**
     * Whether {@code pattern} may use the complement operator: {@code syntaxFlags} has {@link #COMPLEMENT} and the pattern
     * has a {@code ~}. When it does not, Lucene reads the pattern as this class does, with {@link #COMPLEMENT} removed.
     */
    public static boolean mayUseComplement(String pattern, int syntaxFlags) {
        return (syntaxFlags & COMPLEMENT) != 0 && pattern.indexOf('~') >= 0;
    }

    /**
     * A parsed pattern: Lucene's parse tree with each top-level {@code ~X} replaced by a named automaton, and the operands
     * those names stand for, each parsed the same way. Every part is parsed before anything is built, so syntax errors win
     * over determinize errors, as on Lucene 10.
     * <p>
     * A caller that walks the tree itself must build each named automaton that has a {@link #complementOperand} as the
     * complement of that operand, with a determinize work limit of {@link #COMPLEMENT_DETERMINIZE_WORK_LIMIT}, which is what
     * {@link #toAutomaton()} does.
     */
    public static final class Parsed implements AutomatonProvider {
        private final RegExp regExp;
        private final Map<String, Parsed> operands;

        private Parsed(RegExp regExp, Map<String, Parsed> operands) {
            this.regExp = regExp;
            this.operands = operands;
        }

        private static Parsed of(String pattern, int luceneSyntaxFlags, int matchFlags) {
            Scanner scanner = new Scanner(pattern, luceneSyntaxFlags, matchFlags);
            scanner.scan();
            if (scanner.complements.isEmpty()) {
                return new Parsed(new RegExp(pattern, luceneSyntaxFlags, matchFlags), Map.of());
            }
            String prefix = scanner.placeholderPrefix();
            StringBuilder rewritten = new StringBuilder(pattern.length());
            Map<String, Parsed> operands = new HashMap<>();
            int copied = 0;
            for (Complement complement : scanner.complements) {
                copy(pattern, copied, complement.start(), scanner.lessThanToEscape, rewritten);
                String name = prefix + operands.size();
                operands.put(name, of(complement.operand(), luceneSyntaxFlags, matchFlags));
                rewritten.append('<').append(name).append('>');
                copied = complement.end();
            }
            copy(pattern, copied, pattern.length(), scanner.lessThanToEscape, rewritten);
            // Placeholders are named automata, so the rewritten pattern needs AUTOMATON
            return new Parsed(new RegExp(rewritten.toString(), luceneSyntaxFlags | RegExp.AUTOMATON, matchFlags), operands);
        }

        /** The parse tree, with a {@link RegExp.Kind#REGEXP_AUTOMATON} node in place of each top-level {@code ~X}. */
        public RegExp regExp() {
            return regExp;
        }

        /**
         * The operand of the complement that the named automaton {@code name} stands for, or {@code null} if {@code name}
         * is one the user wrote, which is not found, as on Lucene 10.
         */
        @Nullable
        public Parsed complementOperand(String name) {
            return operands.get(name);
        }

        /** Copies {@code pattern[from, to)}, putting a backslash before each {@code <} that must stay a plain character. */
        private static void copy(String pattern, int from, int to, List<Integer> lessThanToEscape, StringBuilder out) {
            int copied = from;
            for (int at : lessThanToEscape) {
                if (at >= from && at < to) {
                    out.append(pattern, copied, at).append('\\');
                    copied = at;
                }
            }
            out.append(pattern, copied, to);
        }

        /**
         * Builds the automaton with Lucene, as {@link RegexpComplement#toAutomaton} does, but without turning a
         * {@link StackOverflowError} into an {@link IllegalArgumentException}.
         */
        public Automaton toAutomaton() {
            return operands.isEmpty() ? regExp.toAutomaton() : regExp.toAutomaton(this);
        }

        /**
         * Called by Lucene when its build reaches {@code <name>}. A name that is not one of ours is one the user wrote,
         * which Lucene then reports as not found, as on Lucene 10.
         */
        @Override
        public Automaton getAutomaton(String name) {
            Parsed operand = operands.get(name);
            if (operand == null) {
                return null;
            }
            return Operations.complement(operand.toAutomaton(), COMPLEMENT_DETERMINIZE_WORK_LIMIT);
        }
    }

    /** One top-level {@code ~X}: where it starts and ends in the pattern, and the text of {@code X}. */
    private record Complement(int start, int end, String operand) {}

    /**
     * Walks a pattern with Lucene 10's {@link RegExp} grammar, without building anything, to find each top-level {@code ~}
     * and the item it applies to. The parse methods mirror Lucene's methods of the same name, so items end where Lucene
     * ends them. Inside character classes, quoted strings and {@code <...>}, and after a backslash, {@code ~} is a plain
     * character. Where Lucene expects an item, any character is one, so {@code ~)} and {@code ~|a} are valid.
     * <p>
     * The walk also makes every check Lucene makes while parsing, with Lucene's messages, so errors point into the pattern
     * the user wrote, not the rewritten one.
     */
    private static final class Scanner {
        private static final String LETTERS_AND_BACKSLASH = "\\ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        private static final String PREDEFINED_CLASSES = "\\dDsSwW";

        private final String pattern;
        private final int flags;
        /**
         * The rewritten pattern turns AUTOMATON on. Without AUTOMATON or INTERVAL, {@code <} was a plain character, so
         * it gets a backslash to stay one.
         */
        private final boolean escapeLessThan;
        private int pos;
        /** Above zero inside the operand of a {@code ~}, whose own complements are found when the operand is rewritten. */
        private int nested;

        final List<Complement> complements = new ArrayList<>();
        final List<Integer> lessThanToEscape = new ArrayList<>();
        final Set<String> userAutomatonNames = new HashSet<>();

        Scanner(String pattern, int luceneSyntaxFlags, int matchFlags) {
            this.pattern = pattern;
            // like Lucene, one set of flags: syntax flags are at most 0xff and match flags above it
            this.flags = luceneSyntaxFlags | matchFlags;
            this.escapeLessThan = check(RegExp.AUTOMATON) == false && check(RegExp.INTERVAL) == false;
        }

        void scan() {
            parseUnionExp();
            if (more()) {
                throw new IllegalArgumentException("end-of-string expected at position " + pos);
            }
        }

        /** A prefix for placeholder names that no name the user wrote starts with, so a user's name never resolves to ours. */
        String placeholderPrefix() {
            String prefix = "complement";
            while (startsAny(prefix)) {
                prefix += "_";
            }
            return prefix;
        }

        private boolean startsAny(String prefix) {
            for (String name : userAutomatonNames) {
                if (name.startsWith(prefix)) {
                    return true;
                }
            }
            return false;
        }

        private void parseUnionExp() {
            parseInterExp();
            while (match('|')) {
                parseInterExp();
            }
        }

        private void parseInterExp() {
            parseConcatExp();
            while (check(RegExp.INTERSECTION) && match('&')) {
                parseConcatExp();
            }
        }

        private void parseConcatExp() {
            parseRepeatExp();
            while (more() && peek(")|") == false && (check(RegExp.INTERSECTION) == false || peek("&") == false)) {
                parseRepeatExp();
            }
        }

        private void parseRepeatExp() {
            parseComplExp();
            while (peek("?*+{")) {
                if (match('{')) {
                    int start = pos;
                    while (peek("0123456789")) {
                        next();
                    }
                    if (start == pos) {
                        throw new IllegalArgumentException("integer expected at position " + pos);
                    }
                    // parsed as Lucene parses it, so a count too large for an int fails the same way
                    int min = Integer.parseInt(pattern.substring(start, pos));
                    int max = -1;
                    if (match(',')) {
                        start = pos;
                        while (peek("0123456789")) {
                            next();
                        }
                        if (start != pos) {
                            max = Integer.parseInt(pattern.substring(start, pos));
                        }
                    } else {
                        max = min;
                    }
                    if (match('}') == false) {
                        throw new IllegalArgumentException("expected '}' at position " + pos);
                    }
                    if (max != -1 && min > max) {
                        throw new IllegalArgumentException("invalid repetition range(out of order): " + min + ".." + max);
                    }
                } else {
                    next();
                }
            }
        }

        private void parseComplExp() {
            if (match('~') == false) {
                parseCharClassExp();
                return;
            }
            int start = pos - 1;
            int operandStart = pos;
            nested++;
            parseComplExp();
            nested--;
            if (nested == 0) {
                complements.add(new Complement(start, pos, pattern.substring(operandStart, pos)));
            }
        }

        private void parseCharClassExp() {
            if (match('[') == false) {
                parseSimpleExp();
                return;
            }
            match('^');
            parseCharClasses();
            if (match(']') == false) {
                throw new IllegalArgumentException("expected ']' at position " + pos);
            }
        }

        private void parseCharClasses() {
            // Lucene checks ranges once the members are read, before it looks for ']', unless CASE_INSENSITIVE_RANGE
            // expands each range as it reads it; either way the first range out of order is the one reported
            IllegalArgumentException outOfOrder = null;
            // like Lucene, the first member is read before looking for ']', so "[]a]" is the class of ']' and 'a'
            do {
                if (match('\\')) {
                    if (peek(LETTERS_AND_BACKSLASH)) {
                        expandPreDefined();
                    } else {
                        next();
                    }
                } else {
                    int from = parseCharExp();
                    if (match('-')) {
                        int to = parseCharExp();
                        if (from > to) {
                            IllegalArgumentException e = new IllegalArgumentException(
                                "invalid range: from (" + from + ") cannot be > to (" + to + ")"
                            );
                            if (check(RegExp.CASE_INSENSITIVE_RANGE)) {
                                throw e;
                            }
                            if (outOfOrder == null) {
                                outOfOrder = e;
                            }
                        }
                    }
                }
            } while (more() && peek("]") == false);
            if (outOfOrder != null) {
                throw outOfOrder;
            }
        }

        /** After a backslash followed by a letter or a backslash: a predefined class such as {@code \d}, or an error. */
        private void expandPreDefined() {
            if (peek(PREDEFINED_CLASSES)) {
                next();
            } else {
                // Lucene's message, which shows the letter as its code point
                throw new IllegalArgumentException("invalid character class \\" + next());
            }
        }

        private void parseSimpleExp() {
            if (match('.')) {
                return;
            }
            if (check(RegExp.EMPTY) && match('#')) {
                return;
            }
            if (check(RegExp.ANYSTRING) && match('@')) {
                return;
            }
            if (match('"')) {
                while (more() && peek("\"") == false) {
                    next();
                }
                if (match('"') == false) {
                    throw new IllegalArgumentException("expected '\"' at position " + pos);
                }
                return;
            }
            if (match('(')) {
                if (match(')')) {
                    return;
                }
                parseUnionExp();
                if (match(')') == false) {
                    throw new IllegalArgumentException("expected ')' at position " + pos);
                }
                return;
            }
            if ((check(RegExp.AUTOMATON) || check(RegExp.INTERVAL)) && match('<')) {
                int start = pos;
                while (more() && peek(">") == false) {
                    next();
                }
                if (match('>') == false) {
                    throw new IllegalArgumentException("expected '>' at position " + pos);
                }
                String s = pattern.substring(start, pos - 1);
                int dash = s.indexOf('-');
                if (dash == -1) {
                    // Lucene refuses a name without AUTOMATON while parsing. Unlike the other checks here, this one can change
                    // the result, not only the message. The rewritten pattern has AUTOMATON, so Lucene would parse the name,
                    // and a too-complex complement before it would be reported instead.
                    if (check(RegExp.AUTOMATON) == false) {
                        throw new IllegalArgumentException("interval syntax error at position " + (pos - 1));
                    }
                    userAutomatonNames.add(s);
                    return;
                }
                if (check(RegExp.INTERVAL) == false) {
                    throw new IllegalArgumentException("illegal identifier at position " + (pos - 1));
                }
                try {
                    if (dash == 0 || dash == s.length() - 1 || dash != s.lastIndexOf('-')) {
                        throw new NumberFormatException();
                    }
                    Integer.parseInt(s.substring(0, dash));
                    Integer.parseInt(s.substring(dash + 1));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("interval syntax error at position " + (pos - 1), e);
                }
                return;
            }
            if (match('\\')) {
                if (peek(LETTERS_AND_BACKSLASH)) {
                    expandPreDefined();
                } else {
                    next();
                }
                return;
            }
            if (escapeLessThan && nested == 0 && peek("<")) {
                lessThanToEscape.add(pos);
            }
            next();
        }

        private int parseCharExp() {
            match('\\');
            return next();
        }

        private boolean peek(String s) {
            return more() && s.indexOf(pattern.codePointAt(pos)) != -1;
        }

        private boolean match(int c) {
            if (more() && pattern.codePointAt(pos) == c) {
                pos += Character.charCount(c);
                return true;
            }
            return false;
        }

        private boolean more() {
            return pos < pattern.length();
        }

        private int next() {
            if (more() == false) {
                throw new IllegalArgumentException("unexpected end-of-string");
            }
            int c = pattern.codePointAt(pos);
            pos += Character.charCount(c);
            return c;
        }

        private boolean check(int flag) {
            return (flags & flag) != 0;
        }
    }
}
