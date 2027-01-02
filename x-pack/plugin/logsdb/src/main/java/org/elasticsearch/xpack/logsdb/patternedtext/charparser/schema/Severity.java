/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The schema's top-level {@code severity} section: how the log level of a message is found. Severity is not a token type and the
 * parser does not use this section, so it does not affect templates or template ids. Severity is detected once per template by
 * regular expression {@code rules} run on the template text (see {@code TemplateSeverity}); new rules need no code.
 *
 * <p>Each rule has exactly one capture group, which captures the level word or letter. Three shorthands are expanded by the loader:
 * {@code {word}} is the keys of {@code words}, longest first then alphabetical, joined with {@code |}; {@code {WORD}} is the same in
 * upper case; {@code {letter}} is a character class of the keys of {@code letters}, in alphabetical order. The expanded rules are
 * joined, in order, into one alternation {@code (?:r1)|(?:r2)|...}, see {@link #pattern()}.
 *
 * <p>The rules are limited to the syntax that {@code java.util.regex} and Go's {@code regexp} treat identically, so that ports of
 * the parser can run the same rules: literals and the escapes {@code \t \\ \[ \] \( \) \. \| \- \^ \$ \* \+ \? \{ \}}, character
 * classes with ranges and negation, groups {@code (...)} and {@code (?:...)}, scoped case-insensitivity {@code (?i:...)},
 * alternation, the greedy quantifiers {@code ? * + {n} {n,} {n,m}} and the anchors {@code ^ $}, which are those of the whole template.
 * Everything else is rejected when the schema is loaded: lookaround, backreferences, named groups, lazy and possessive quantifiers,
 * the {@code \b \w \s \d \p}-style classes and boundaries, other inline flags, an unescaped {@code .}, and more or fewer than one
 * capture group.
 *
 * @param detect whether templates are searched for a severity
 * @param words the severity words, in lower case, mapped to their OpenTelemetry SeverityNumber (1 to 24)
 * @param letters single-letter levels (an upper-case ASCII letter, as in Android logcat's {@code D}), mapped to their number;
 *                empty when the section has none
 * @param rules the raw regular expression rules, before the expansion of the shorthands; empty when the section has none, in which
 *              case no template has a severity
 */
public record Severity(Detect detect, SortedMap<String, Integer> words, SortedMap<Character, Integer> letters, List<String> rules) {

    /** The longest severity word: a word is matched packed into at most two longs, one byte per letter. */
    public static final int MAX_WORD_LENGTH = 16;
    public static final int MIN_SEVERITY_NUMBER = 1;
    public static final int MAX_SEVERITY_NUMBER = 24;

    /** Which severity word of a template is reported. */
    public enum Detect {
        /** None: templates are not searched for severity words. */
        NONE,
        /** The first severity word of the template. */
        FIRST;

        /** The name used in the schema and in the compiled schema export. */
        public String schemaName() {
            return name().toLowerCase(Locale.ROOT);
        }

        static Detect fromSchema(String value) {
            for (Detect detect : values()) {
                if (detect.schemaName().equals(value)) {
                    return detect;
                }
            }
            throw new IllegalArgumentException("unknown severity detect [" + value + "], expected one of [none, first]");
        }
    }

    public Severity {
        if (words.isEmpty()) {
            throw new IllegalArgumentException("severity words must not be empty");
        }
        words = Collections.unmodifiableSortedMap(new TreeMap<>(words));
        letters = Collections.unmodifiableSortedMap(new TreeMap<>(letters));
        rules = List.copyOf(rules);
        for (int i = 0; i < rules.size(); i++) {
            validateRule(i, rules.get(i));
        }
        // fail now rather than when the first template is checked
        expand(words, letters, rules);
    }

    /** A section without single-letter levels or rules. */
    public Severity(Detect detect, SortedMap<String, Integer> words) {
        this(detect, words, new TreeMap<>(), List.of());
    }

    /**
     * The rules, with their shorthands expanded and joined into one alternation {@code (?:r1)|(?:r2)|...}, or the empty string when
     * there are no rules. This is what {@code TemplateSeverity} runs, and what the compiled schema export carries so that a port can
     * check its own expansion against it.
     */
    public String pattern() {
        return expand(words, letters, rules);
    }

    private static String expand(SortedMap<String, Integer> words, SortedMap<Character, Integer> letters, List<String> rules) {
        List<String> byLength = new ArrayList<>(words.keySet());
        byLength.sort((a, b) -> a.length() != b.length() ? Integer.compare(b.length(), a.length()) : a.compareTo(b));
        StringBuilder lower = new StringBuilder();
        for (String word : byLength) {
            if (lower.isEmpty() == false) {
                lower.append('|');
            }
            appendEscaped(lower, word);
        }
        String wordAlternation = lower.toString();
        String upperAlternation = wordAlternation.toUpperCase(Locale.ROOT);
        String letterClass = null;
        if (letters.isEmpty() == false) {
            StringBuilder letterBuilder = new StringBuilder("[");
            for (Character letter : letters.keySet()) {
                appendEscaped(letterBuilder, String.valueOf(letter));
            }
            letterClass = letterBuilder.append(']').toString();
        }
        StringBuilder pattern = new StringBuilder();
        for (int i = 0; i < rules.size(); i++) {
            String rule = rules.get(i);
            if (rule.contains(LETTER_SHORTHAND) && letterClass == null) {
                throw new IllegalArgumentException(
                    "severity rule [" + i + "] uses " + LETTER_SHORTHAND + " but the section has no letters"
                );
            }
            if (pattern.isEmpty() == false) {
                pattern.append('|');
            }
            pattern.append("(?:")
                .append(
                    rule.replace(WORD_SHORTHAND, wordAlternation)
                        .replace(UPPER_WORD_SHORTHAND, upperAlternation)
                        .replace(LETTER_SHORTHAND, letterClass == null ? "" : letterClass)
                )
                .append(')');
        }
        return pattern.toString();
    }

    /** Backslash-escapes the regex metacharacters, so that the result is a literal for java.util.regex and Go alike. */
    private static void appendEscaped(StringBuilder builder, String literal) {
        for (int i = 0; i < literal.length(); i++) {
            char c = literal.charAt(i);
            if ("\\.+*?()|[]{}^$-".indexOf(c) >= 0) {
                builder.append('\\');
            }
            builder.append(c);
        }
    }

    /**
     * Checks that the raw rule is in the allowed subset (see the class documentation) and has exactly one capture group.
     *
     * @param index the position of the rule in the schema, for the error message
     */
    private static void validateRule(int index, String rule) {
        String prefix = "severity rule [" + index + "] ";
        if (rule.isEmpty()) {
            throw new IllegalArgumentException(prefix + "must not be empty");
        }
        int length = rule.length();
        int groups = 0;
        int depth = 0;
        // whether the previous item can take a quantifier, and whether it is a quantifier (so that ? and + would make it lazy or
        // possessive)
        boolean atom = false;
        boolean quantifier = false;
        int i = 0;
        while (i < length) {
            char c = rule.charAt(i);
            if (c == '\\') {
                checkEscape(prefix, rule, i);
                i += 2;
                atom = true;
                quantifier = false;
            } else if (c == '[') {
                i = scanClass(prefix, rule, i);
                atom = true;
                quantifier = false;
            } else if (c == '(') {
                depth++;
                if (rule.startsWith("(?:", i)) {
                    i += 3;
                } else if (rule.startsWith("(?i:", i)) {
                    i += 4;
                } else if (rule.startsWith("(?=", i) || rule.startsWith("(?!", i)) {
                    throw new IllegalArgumentException(prefix + "lookaround is not supported, at position " + i);
                } else if (rule.startsWith("(?<", i) || rule.startsWith("(?P", i)) {
                    throw new IllegalArgumentException(
                        prefix + "lookbehind (lookaround) and named groups are not supported, at position " + i
                    );
                } else if (rule.startsWith("(?", i)) {
                    throw new IllegalArgumentException(
                        prefix + "inline flags other than the scoped (?i: are not supported, at position " + i
                    );
                } else {
                    groups++;
                    i++;
                }
                atom = false;
                quantifier = false;
            } else if (c == ')') {
                if (depth == 0) {
                    throw new IllegalArgumentException(prefix + "has an unbalanced ')' at position " + i);
                }
                depth--;
                i++;
                atom = true;
                quantifier = false;
            } else if (c == '|') {
                i++;
                atom = false;
                quantifier = false;
            } else if (c == '^' || c == '$') {
                i++;
                atom = false;
                quantifier = false;
            } else if (c == '?' || c == '*' || c == '+') {
                if (quantifier && c == '?') {
                    throw new IllegalArgumentException(prefix + "lazy quantifiers are not supported, at position " + i);
                }
                if (quantifier && c == '+') {
                    throw new IllegalArgumentException(prefix + "possessive quantifiers are not supported, at position " + i);
                }
                if (atom == false) {
                    throw new IllegalArgumentException(prefix + "has nothing to repeat at position " + i);
                }
                i++;
                atom = false;
                quantifier = true;
            } else if (c == '{') {
                String shorthand = shorthandAt(rule, i);
                if (shorthand != null) {
                    i += shorthand.length();
                    atom = true;
                    quantifier = false;
                } else {
                    i = scanBounds(prefix, rule, i, atom);
                    atom = false;
                    quantifier = true;
                }
            } else if (c == '.') {
                throw new IllegalArgumentException(prefix + "has an unescaped '.' at position " + i + ", write \\. for a dot");
            } else if (c == '}' || c == ']') {
                throw new IllegalArgumentException(
                    prefix + "has an unescaped '" + c + "' at position " + i + ", escape it with a backslash"
                );
            } else {
                checkPrintable(prefix, c, i);
                i++;
                atom = true;
                quantifier = false;
            }
        }
        if (depth != 0) {
            throw new IllegalArgumentException(prefix + "has an unbalanced '('");
        }
        if (groups != 1) {
            throw new IllegalArgumentException(prefix + "must have exactly one capturing group, found " + groups);
        }
    }

    private static final String WORD_SHORTHAND = "{word}";
    private static final String UPPER_WORD_SHORTHAND = "{WORD}";
    private static final String LETTER_SHORTHAND = "{letter}";
    private static final String ALLOWED_ESCAPES = "t\\[]().|-^$*+?{}";
    private static final int MAX_REPEAT = 1000;

    private static String shorthandAt(String rule, int i) {
        for (String shorthand : new String[] { WORD_SHORTHAND, UPPER_WORD_SHORTHAND, LETTER_SHORTHAND }) {
            if (rule.startsWith(shorthand, i)) {
                return shorthand;
            }
        }
        return null;
    }

    /** Checks the escape sequence starting at the backslash at {@code i}. */
    private static void checkEscape(String prefix, String rule, int i) {
        if (i + 1 >= rule.length()) {
            throw new IllegalArgumentException(prefix + "ends with a backslash");
        }
        char escaped = rule.charAt(i + 1);
        if (ALLOWED_ESCAPES.indexOf(escaped) >= 0) {
            return;
        }
        if (escaped >= '0' && escaped <= '9') {
            throw new IllegalArgumentException(
                prefix + "has a backreference [\\" + escaped + "] at position " + i + ", which is not supported"
            );
        }
        throw new IllegalArgumentException(prefix + "has an unsupported escape [\\" + escaped + "] at position " + i);
    }

    private static void checkPrintable(String prefix, char c, int i) {
        if (c < 0x20 || c > 0x7e) {
            throw new IllegalArgumentException(
                prefix
                    + "may only have printable ASCII characters, found [U+"
                    + String.format(Locale.ROOT, "%04X", (int) c)
                    + "] at position "
                    + i
            );
        }
    }

    /** Scans the bounds {@code {n}}, {@code {n,}} or {@code {n,m}} at {@code start}, and returns the position after them. */
    private static int scanBounds(String prefix, String rule, int start, boolean canRepeat) {
        int close = rule.indexOf('}', start);
        String bounds = close < 0 ? "" : rule.substring(start + 1, close);
        int comma = bounds.indexOf(',');
        String min = comma < 0 ? bounds : bounds.substring(0, comma);
        String max = comma < 0 ? bounds : bounds.substring(comma + 1);
        if (isNumber(min) == false || (comma >= 0 && max.isEmpty() == false && isNumber(max) == false)) {
            throw new IllegalArgumentException(
                prefix + "has an unescaped '{' at position " + start + " that is not a quantifier, write \\{ for a brace"
            );
        }
        if (canRepeat == false) {
            throw new IllegalArgumentException(prefix + "has nothing to repeat at position " + start);
        }
        int minValue = Integer.parseInt(min);
        int maxValue = max.isEmpty() ? minValue : Integer.parseInt(max);
        if (minValue > MAX_REPEAT || maxValue > MAX_REPEAT || minValue > maxValue) {
            throw new IllegalArgumentException(prefix + "has an invalid quantifier [" + rule.substring(start, close + 1) + "]");
        }
        return close + 1;
    }

    private static boolean isNumber(String digits) {
        if (digits.isEmpty() || digits.length() > 4) {
            return false;
        }
        for (int i = 0; i < digits.length(); i++) {
            if (digits.charAt(i) < '0' || digits.charAt(i) > '9') {
                return false;
            }
        }
        return true;
    }

    /** Scans the character class starting at the '[' at {@code start}, and returns the position after its ']'. */
    private static int scanClass(String prefix, String rule, int start) {
        int length = rule.length();
        int i = start + 1;
        if (i < length && rule.charAt(i) == '^') {
            i++;
        }
        if (i < length && rule.charAt(i) == ']') {
            throw new IllegalArgumentException(prefix + "has an empty character class at position " + start);
        }
        while (i < length && rule.charAt(i) != ']') {
            int low = classCharacter(prefix, rule, i);
            i += rule.charAt(i) == '\\' ? 2 : 1;
            if (i + 1 < length && rule.charAt(i) == '-' && rule.charAt(i + 1) != ']') {
                int high = classCharacter(prefix, rule, i + 1);
                if (low > high) {
                    throw new IllegalArgumentException(prefix + "has an invalid range in the character class at position " + start);
                }
                i += rule.charAt(i + 1) == '\\' ? 3 : 2;
            }
        }
        if (i >= length) {
            throw new IllegalArgumentException(prefix + "has an unterminated character class at position " + start);
        }
        return i + 1;
    }

    /** The character of the class item at {@code i}: a literal or an escape, never a nested class or an intersection. */
    private static int classCharacter(String prefix, String rule, int i) {
        char c = rule.charAt(i);
        if (c == '\\') {
            checkEscape(prefix, rule, i);
            char escaped = rule.charAt(i + 1);
            return escaped == 't' ? '\t' : escaped;
        }
        if (c == '[') {
            throw new IllegalArgumentException(prefix + "has a nested character class or a POSIX class at position " + i);
        }
        if (c == '&' && i + 1 < rule.length() && rule.charAt(i + 1) == '&') {
            throw new IllegalArgumentException(prefix + "has a character class intersection at position " + i);
        }
        if (c == '{' && shorthandAt(rule, i) != null) {
            throw new IllegalArgumentException(prefix + "has a shorthand inside a character class at position " + i);
        }
        checkPrintable(prefix, c, i);
        return c;
    }

    /**
     * Parses the {@code severity} section of the schema YAML.
     *
     * @param section the section as read from the YAML
     */
    static Severity parse(Map<String, Object> section) {
        Detect detect = Detect.fromSchema(String.valueOf(required(section, "detect")));
        Object rawWords = required(section, "words");
        if (rawWords instanceof Map<?, ?> == false) {
            throw new IllegalArgumentException("severity words must be a map of words to SeverityNumber values");
        }
        SortedMap<String, Integer> words = new TreeMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) rawWords).entrySet()) {
            String word = String.valueOf(entry.getKey());
            for (int i = 0; i < word.length(); i++) {
                char c = word.charAt(i);
                if ((c < 'a' || c > 'z') && (c < 'A' || c > 'Z')) {
                    throw new IllegalArgumentException("severity word [" + word + "] must consist of ASCII letters only");
                }
            }
            if (word.isEmpty()) {
                throw new IllegalArgumentException("severity words must not be empty strings");
            }
            if (word.length() > MAX_WORD_LENGTH) {
                throw new IllegalArgumentException("severity word [" + word + "] is longer than " + MAX_WORD_LENGTH + " letters");
            }
            int number = severityNumber(entry.getValue(), word);
            String lowerCase = word.toLowerCase(Locale.ROOT);
            if (words.put(lowerCase, number) != null) {
                throw new IllegalArgumentException("duplicate severity word [" + lowerCase + "] (words are matched case-insensitively)");
            }
        }
        SortedMap<Character, Integer> letters = new TreeMap<>();
        Object rawLetters = section.get("letters");
        if (rawLetters != null) {
            if (rawLetters instanceof Map<?, ?> == false) {
                throw new IllegalArgumentException("severity letters must be a map of letters to SeverityNumber values");
            }
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) rawLetters).entrySet()) {
                String letter = String.valueOf(entry.getKey());
                if (letter.length() != 1 || letter.charAt(0) < 'A' || letter.charAt(0) > 'Z') {
                    throw new IllegalArgumentException("severity letter [" + letter + "] must be a single upper-case ASCII letter");
                }
                if (letters.put(letter.charAt(0), severityNumber(entry.getValue(), letter)) != null) {
                    throw new IllegalArgumentException("duplicate severity letter [" + letter + "]");
                }
            }
        }
        List<String> rules = new ArrayList<>();
        Object rawRules = section.get("rules");
        if (rawRules != null) {
            if (rawRules instanceof List<?> == false) {
                throw new IllegalArgumentException("severity rules must be a list of regular expressions");
            }
            for (Object rule : (List<?>) rawRules) {
                if (rule instanceof String == false) {
                    throw new IllegalArgumentException("severity rule [" + rules.size() + "] must be a string, got [" + rule + "]");
                }
                rules.add((String) rule);
            }
        }
        return new Severity(detect, words, letters, rules);
    }

    private static int severityNumber(Object value, String wordOrLetter) {
        int number = toInt(value, "number of [" + wordOrLetter + "]");
        if (number < MIN_SEVERITY_NUMBER || number > MAX_SEVERITY_NUMBER) {
            throw new IllegalArgumentException(
                "severity number of ["
                    + wordOrLetter
                    + "] must be between "
                    + MIN_SEVERITY_NUMBER
                    + " and "
                    + MAX_SEVERITY_NUMBER
                    + ", got ["
                    + number
                    + "]"
            );
        }
        return number;
    }

    private static Object required(Map<String, Object> section, String field) {
        Object value = section.get(field);
        if (value == null) {
            throw new IllegalArgumentException("missing severity field [" + field + "]");
        }
        return value;
    }

    private static int toInt(Object value, String what) {
        if (value instanceof Integer i) {
            return i;
        }
        throw new IllegalArgumentException("severity " + what + " must be an integer, got [" + value + "]");
    }
}
