/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema.Severity;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds the severity (log level) of a message from its template, so that it is detected once per template rather than for every
 * message. Severity words are never arguments, so every message of a template has the same severity.
 *
 * <p>The schema's severity rules (see {@link Severity}), expanded and joined into one alternation, are run on the template text,
 * placeholders ({@code %I}, {@code %T}...) included. The leftmost match wins, and the earlier rule wins a tie. The first non-empty
 * capture group of the match is the level: a single character is looked up among the section's letters (case-sensitive), anything
 * else among its words (lower-cased). A template with no match, or whose capture is in neither, has no severity.
 *
 * <p>An instance compiles the pattern once. It is not thread-safe only in that it allocates a matcher per template.
 */
public final class TemplateSeverity {

    /**
     * A template's severity.
     *
     * @param number the severity word's number (with the default schema, its OpenTelemetry SeverityNumber)
     * @param word the severity word (lower case) or letter as written in the schema, not as written in the template
     */
    public record Match(int number, String word) {}

    private final Severity section;
    // null when detection is off or there are no rules
    private final Pattern pattern;

    public TemplateSeverity(Severity section) {
        this.section = section;
        String expanded = section.pattern();
        this.pattern = section.detect() == Severity.Detect.FIRST && expanded.isEmpty() == false
            ? Pattern.compile(endOfTemplate(expanded))
            : null;
    }

    /**
     * Returns the severity of the given template under the given schema section, or {@code null} when it has none, when the section
     * is {@code null} or when its {@code detect} is {@code none}.
     */
    public static Match detect(String template, Severity section) {
        return section == null ? null : new TemplateSeverity(section).detect(template);
    }

    /** Returns the severity of the given template, or {@code null} when it has none or detection is off. */
    public Match detect(String template) {
        if (pattern == null) {
            return null;
        }
        Matcher matcher = pattern.matcher(template);
        if (matcher.find() == false) {
            return null;
        }
        for (int group = 1; group <= matcher.groupCount(); group++) {
            String captured = matcher.group(group);
            if (captured == null || captured.isEmpty()) {
                continue;
            }
            if (captured.length() == 1) {
                Integer number = section.letters().get(captured.charAt(0));
                return number == null ? null : new Match(number, captured);
            }
            String word = captured.toLowerCase(Locale.ROOT);
            Integer number = section.words().get(word);
            return number == null ? null : new Match(number, word);
        }
        return null;
    }

    /**
     * Makes {@code $} match only at the very end of the template, as it does in Go, rather than also before a final line terminator,
     * as it does in Java, by writing it as {@code \z}. The pattern is valid, so an escape is always a pair and a class always closes.
     */
    private static String endOfTemplate(String expanded) {
        StringBuilder builder = new StringBuilder(expanded.length() + 8);
        boolean inClass = false;
        for (int i = 0; i < expanded.length(); i++) {
            char c = expanded.charAt(i);
            if (c == '\\') {
                builder.append(c).append(expanded.charAt(++i));
            } else if (c == '[') {
                inClass = true;
                builder.append(c);
            } else if (c == ']') {
                inClass = false;
                builder.append(c);
            } else if (c == '$' && inClass == false) {
                builder.append("\\z");
            } else {
                builder.append(c);
            }
        }
        return builder.toString();
    }
}
