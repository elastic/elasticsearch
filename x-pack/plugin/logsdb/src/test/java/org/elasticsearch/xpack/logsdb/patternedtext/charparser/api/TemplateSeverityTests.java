/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.CharParser;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.Schema;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.Severity;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Severity detection from a template with the default schema's six severity rules, and with custom rules.
 */
public class TemplateSeverityTests extends ESTestCase {

    private static final Severity SECTION = Schema.getInstance().getSeverity();

    private final TemplateSeverity severity = new TemplateSeverity(SECTION);

    // rule 1: an upper-case level word
    public void testUpperCaseWord() {
        assertSeverity("x ERROR y", 17, "error");
        assertSeverity("KERNEL INFO", 9, "info");
        assertSeverity("FATAL: x", 21, "fatal");
        assertSeverity("(WARN) x", 13, "warn");
        assertSeverity("x \"FATAL\"", 21, "fatal");
        assertNoSeverity("x Error y");
        assertNoSeverity("x error y");
        assertNoSeverity("java.ERROR x");
        assertNoSeverity("ERROR.x y");
        assertNoSeverity("x ERROR=1");
        assertNoSeverity("XERROR y");
        assertNoSeverity("x ERRORS y");
        assertNoSeverity("x ERROR1 y");
        assertNoSeverity("java.lang.Error");
    }

    // rule 2: bracketed
    public void testBracketed() {
        assertSeverity("[error] x", 17, "error");
        assertSeverity("<WARN> x", 13, "warn");
        assertSeverity("x [Info]: y", 9, "info");
        assertSeverity("x [debug], y", 5, "debug");
        assertSeverity("a|[trace]|b", 1, "trace");
        assertNoSeverity("[errors] x");
        assertNoSeverity("x[error] y");
        assertNoSeverity("[error]x");
        assertNoSeverity("[error x");
    }

    // rule 3: after a placeholder or a punctuation-only token
    public void testAfterPlaceholderOrPunctuation() {
        assertSeverity("%T, Info  CBS", 9, "info");
        assertSeverity("%T - warn x", 13, "warn");
        assertSeverity("%T Error x", 17, "error");
        assertSeverity("%I-%I %L (error) x", 17, "error");
        assertSeverity("-- notice x", 10, "notice");
        assertSeverity("%T \"info\": x", 9, "info");
        // a letter is not a level word
        assertNoSeverity("%A I cache:");
        assertNoSeverity("%T X cache");
        // not after a word
        assertNoSeverity("CPU: Trace cache:");
        assertNoSeverity("Received Capture notice id:");
        assertNoSeverity("x info y");
        assertNoSeverity("%T information_x");
    }

    // rule 4: prefix, "word:"
    public void testPrefix() {
        assertSeverity("sshd[%I]: error: x", 17, "error");
        assertSeverity("kernel: Warning: x", 13, "warning");
        assertNoSeverity("kernel: warning x");
        assertNoSeverity("kernel:warning: x");
    }

    // rule 5: key=value
    public void testKeyValue() {
        assertSeverity("level=info x", 9, "info");
        assertSeverity("x,severity=Warn;y", 13, "warn");
        assertSeverity("{LEVEL=ERROR,x}", 17, "error");
        assertSeverity("a log_level=debug", 5, "debug");
        assertSeverity("(lvl=err x", 17, "err");
        assertSeverity("x loglevel=INFO|y", 9, "info");
        assertNoSeverity("signalled err=%I");
        assertNoSeverity("mylevel=info x");
        assertNoSeverity("level=infos x");
        assertNoSeverity("level=foo x");
    }

    // rule 6: Android letter after a number or time
    public void testAndroidLetter() {
        for (Map.Entry<Character, Integer> letter : SECTION.letters().entrySet()) {
            assertSeverity("%I-%I %L  %I  %I " + letter.getKey() + " WindowManager: x", letter.getValue(), String.valueOf(letter.getKey()));
        }
        assertSeverity("%I %I D WindowManager:", 5, "D");
        assertSeverity("%I-%I %L %I %I D WindowManager: x", 5, "D");
        // the letter wins over a later word
        assertSeverity("%I-%I %L  %I  %I W Error: x", 13, "W");
        assertNoSeverity("%I d WindowManager: x");
        assertNoSeverity("%I D: x");
        assertNoSeverity("%I D/x");
        assertNoSeverity("%I:D x");
        assertNoSeverity("I am here");
        assertNoSeverity("%I x D WindowManager");
        assertNoSeverity("%I X WindowManager");
        assertNoSeverity("%A D x");
    }

    public void testLeftmostMatchWins() {
        assertSeverity("ERROR while handling INFO request", 17, "error");
        assertSeverity("x [warn] then ERROR", 13, "warn");
        assertSeverity("x ERROR then [warn]", 17, "error");
        assertSeverity("level=info then ERROR", 9, "info");
    }

    public void testEveryWordInEveryCaseForm() {
        for (Map.Entry<String, Integer> entry : SECTION.words().entrySet()) {
            String lower = entry.getKey();
            assertSeverity("x [" + lower + "] y", entry.getValue(), lower);
            assertSeverity("x [" + lower.toUpperCase(Locale.ROOT) + "] y", entry.getValue(), lower);
            assertSeverity("x " + lower.toUpperCase(Locale.ROOT) + " y", entry.getValue(), lower);
            assertSeverity("level=" + lower + " y", entry.getValue(), lower);
        }
    }

    public void testEscapedPercent() {
        assertSeverity("100%% ERROR", 17, "error");
        assertNoSeverity("x %");
    }

    public void testNoSeverity() {
        assertNoSeverity("");
        assertNoSeverity("starting server on port %I");
        assertNoSeverity("%T %I %A");
    }

    public void testTieGoesToTheEarlierRule() {
        SortedMap<String, Integer> words = new TreeMap<>(Map.of("in", 2, "info", 9));
        assertEquals(new TemplateSeverity.Match(2, "in"), detect(words, List.of("^(in)f", "^(info)"), "info"));
        assertEquals(new TemplateSeverity.Match(9, "info"), detect(words, List.of("^(info)", "^(in)f"), "info"));
    }

    public void testNonEmptyGroupAndDictionaryLookup() {
        SortedMap<String, Integer> words = new TreeMap<>(Map.of("info", 9));
        // an empty capture is no severity
        assertNull(detect(words, List.of("(x?)y"), "y"));
        // a capture that is not in the dictionary is no severity
        assertNull(detect(words, List.of("(foo)"), "foo"));
        // words are looked up lower-cased, letters case-sensitively
        assertEquals(new TemplateSeverity.Match(9, "info"), detect(words, List.of("(?i:(INFO))"), "InFo"));
        Severity withLetters = new Severity(Severity.Detect.FIRST, words, new TreeMap<>(Map.of('E', 17)), List.of("^(?i:({letter}))"));
        assertEquals(new TemplateSeverity.Match(17, "E"), new TemplateSeverity(withLetters).detect("E"));
        assertNull(new TemplateSeverity(withLetters).detect("e"));
    }

    public void testEndAnchorIsTheEndOfTheTemplate() {
        SortedMap<String, Integer> words = new TreeMap<>(Map.of("info", 9));
        assertEquals(new TemplateSeverity.Match(9, "info"), detect(words, List.of("(info)$"), "x info"));
        assertNull(detect(words, List.of("(info)$"), "x info\n"));
    }

    public void testNoRules() {
        assertNull(detect(new TreeMap<>(Map.of("info", 9)), List.of(), "info"));
    }

    public void testRuleValidation() {
        assertRuleRejected("(?=x)(info)", "lookaround");
        assertRuleRejected("(?!x)(info)", "lookaround");
        assertRuleRejected("(?<=x)(info)", "named group");
        assertRuleRejected("(?<n>info)", "named group");
        assertRuleRejected("(?P<n>info)", "named group");
        assertRuleRejected("(info)\\1", "backreference");
        assertRuleRejected("(info)x*?", "lazy");
        assertRuleRejected("(info)x+?", "lazy");
        assertRuleRejected("(info)x??", "lazy");
        assertRuleRejected("(info)x{2}?", "lazy");
        assertRuleRejected("(info)x*+", "possessive");
        assertRuleRejected("(info)x++", "possessive");
        assertRuleRejected("(info)x?+", "possessive");
        assertRuleRejected("(info)x{1,2}+", "possessive");
        for (String escape : new String[] { "b", "B", "w", "W", "s", "S", "d", "D", "p", "P", "Q", "E", "n", "A", "z" }) {
            assertRuleRejected("(info)\\" + escape, "unsupported escape");
        }
        assertRuleRejected("(info)[\\w]", "unsupported escape");
        assertRuleRejected("(?i)(info)", "inline flag");
        assertRuleRejected("(?s:(info))", "inline flag");
        assertRuleRejected("(?-i:(info))", "inline flag");
        assertRuleRejected("(?i-s:(info))", "inline flag");
        assertRuleRejected("info", "exactly one capturing group, found 0");
        assertRuleRejected("(?:info)", "exactly one capturing group, found 0");
        assertRuleRejected("(in)(fo)", "exactly one capturing group, found 2");
        assertRuleRejected("((info))", "exactly one capturing group, found 2");
        assertRuleRejected("(info", "unbalanced");
        assertRuleRejected("(info))", "unbalanced");
        assertRuleRejected("(info).", "unescaped '.'");
        assertRuleRejected("(info)]", "unescaped");
        assertRuleRejected("(info)}", "unescaped");
        assertRuleRejected("(info){x}", "unescaped '{'");
        assertRuleRejected("(info){2,1}", "quantifier");
        assertRuleRejected("*(info)", "nothing to repeat");
        assertRuleRejected("(info)**", "nothing to repeat");
        assertRuleRejected("^*(info)", "nothing to repeat");
        assertRuleRejected("(info)[", "unterminated");
        assertRuleRejected("(info)[]x]", "empty character class");
        assertRuleRejected("(info)[a[b]]", "nested");
        assertRuleRejected("(info)[[:alpha:]]", "nested");
        assertRuleRejected("(info)[a&&b]", "intersection");
        assertRuleRejected("(info)[z-a]", "range");
        assertRuleRejected("(info)\u00e9", "printable ASCII");
        assertRuleRejected("(info)\t", "printable ASCII");
        assertRuleRejected("(info)\\", "ends with a backslash");
        assertRuleRejected("", "must not be empty");
        assertRuleRejected("({letter})", "no letters");
        // the allowed subset
        for (String ok : new String[] {
            "(info)",
            "^(?:a|b)?(info)(?:[ \\t|]|$)",
            "(?i:(info))",
            "(?:^|[^A-Za-z0-9._=])(info)",
            "[\\[<]{2,}(info)x{3}y{1,}\\.\\-\\^\\$\\*\\+\\?\\{\\}\\(\\)\\|\\[\\]\\\\\\t",
            "(info)[a-c\\-z-]" }) {
            new Severity(Severity.Detect.FIRST, new TreeMap<>(Map.of("info", 9)), new TreeMap<>(), List.of(ok));
        }
    }

    public void testRuleErrorNamesTheRuleIndex() {
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> new Severity(Severity.Detect.FIRST, new TreeMap<>(Map.of("info", 9)), new TreeMap<>(), List.of("(info)", "(?=x)(info)"))
        );
        assertTrue(e.getMessage(), e.getMessage().startsWith("severity rule [1] "));
    }

    private static void assertRuleRejected(String rule, String messagePart) {
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> new Severity(Severity.Detect.FIRST, new TreeMap<>(Map.of("info", 9)), new TreeMap<>(), List.of(rule))
        );
        assertTrue(rule + ": " + e.getMessage(), e.getMessage().startsWith("severity rule [0] "));
        assertTrue(rule + ": " + e.getMessage(), e.getMessage().contains(messagePart));
    }

    public void testDetectNone() {
        Severity none = new Severity(Severity.Detect.NONE, SECTION.words(), SECTION.letters(), SECTION.rules());
        assertNull(TemplateSeverity.detect("[ERROR] disk full", none));
        assertNull(TemplateSeverity.detect("[ERROR] disk full", null));
        assertEquals(new TemplateSeverity.Match(17, "error"), TemplateSeverity.detect("[ERROR] disk full", SECTION));
    }

    public void testParsedTemplate() throws ParseException {
        CharParser parser = ParserFactory.createCharParser();
        parser.parse("2015-07-29 17:41:41,313 - WARN  [main:QuorumPeer@913] - LOOKING");
        String template = new String(parser.templateUtf8(), 0, parser.templateUtf8Length(), StandardCharsets.UTF_8);
        assertEquals(new TemplateSeverity.Match(13, "warn"), severity.detect(template));
    }

    private static TemplateSeverity.Match detect(SortedMap<String, Integer> words, List<String> rules, String template) {
        return new TemplateSeverity(new Severity(Severity.Detect.FIRST, words, new TreeMap<>(), rules)).detect(template);
    }

    private void assertSeverity(String template, int number, String word) {
        assertEquals(template, new TemplateSeverity.Match(number, word), severity.detect(template));
    }

    private void assertNoSeverity(String template) {
        assertNull(template, severity.detect(template));
    }
}
