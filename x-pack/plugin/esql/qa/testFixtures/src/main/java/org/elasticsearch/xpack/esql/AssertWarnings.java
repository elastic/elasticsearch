/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * How should we assert the warnings returned by ESQL.
 */
public interface AssertWarnings {
    void assertWarnings(List<String> warnings, Object context);

    default String contextMessage(Object context) {
        if (context == null) {
            return "";
        }
        StringBuilder contextBuilder = new StringBuilder();
        contextBuilder.append("Context: ").append(context);
        if (contextBuilder.length() > 1000) {
            contextBuilder.setLength(1000);
            contextBuilder.append("...(truncated)");
        }
        contextBuilder.append("\n");
        return contextBuilder.toString();
    }

    record NoWarnings() implements AssertWarnings {
        @Override
        public void assertWarnings(List<String> warnings, Object context) {
            assertMap(contextMessage(context), warnings.stream().sorted().toList(), matchesList());
        }
    }

    record ExactStrings(List<String> expected) implements AssertWarnings {
        @Override
        public void assertWarnings(List<String> warnings, Object context) {
            assertMap(contextMessage(context), warnings.stream().sorted().toList(), matchesList(expected.stream().sorted().toList()));
        }
    }

    record DeduplicatedStrings(List<String> expected) implements AssertWarnings {
        @Override
        public void assertWarnings(List<String> warnings, Object context) {
            assertMap(
                contextMessage(context),
                warnings.stream().sorted().distinct().toList(),
                matchesList(expected.stream().sorted().toList())
            );
        }
    }

    record AllowedRegexes(List<Pattern> expected) implements AssertWarnings {
        @Override
        public void assertWarnings(List<String> warnings, Object context) {
            for (String warning : warnings) {
                if (expected.stream().noneMatch(x -> x.matcher(warning).matches())) {
                    fail(contextMessage(context) + "Unexpected warning: " + warning);
                }
            }
        }
    }

    /**
     * Every required warning must be returned, and any other warning must match one of the allowed patterns. This is for a test that
     * has to see some warning, declared with {@code warning:}, and may also see others that are not its subject, declared with
     * {@code warningRegex:}.
     *
     * @param deduplicate whether to remove duplicates from the returned warnings before checking them, like
     *                    {@link DeduplicatedStrings}
     */
    record RequiredAndAllowed(List<String> required, List<Pattern> allowed, boolean deduplicate) implements AssertWarnings {
        @Override
        public void assertWarnings(List<String> warnings, Object context) {
            List<String> remaining = new ArrayList<>(deduplicate ? warnings.stream().distinct().toList() : warnings);
            for (String expected : required) {
                assertTrue(
                    contextMessage(context) + "Missing warning: " + expected + "\nReturned: " + warnings,
                    remaining.remove(expected)
                );
            }
            for (String warning : remaining) {
                assertTrue(
                    contextMessage(context) + "Unexpected warning: " + warning,
                    allowed.stream().anyMatch(x -> x.matcher(warning).matches())
                );
            }
        }
    }
}
