/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
        StringBuilder contextBuilder = new StringBuilder("Context: ");
        if (appendContext(contextBuilder, context, 1000) == false) {
            contextBuilder.append("...(truncated)");
        }
        return contextBuilder.append('\n').toString();
    }

    /**
     * Returns whether the entire value fit. Rendering a response collection with toString() can exhaust the test heap.
     */
    private static boolean appendContext(StringBuilder out, Object value, int limit) {
        if (out.length() == limit) {
            return false;
        }
        Iterable<?> items;
        String closing;
        if (value instanceof Map<?, ?> map) {
            out.append('{');
            items = map.entrySet();
            closing = "}";
        } else if (value instanceof List<?> list) {
            out.append('[');
            items = list;
            closing = "]";
        } else if (value instanceof Map.Entry<?, ?> entry) {
            return appendContext(out, entry.getKey(), limit)
                && appendContext(out, "=", limit)
                && out.length() < limit
                && appendContext(out, entry.getValue(), limit);
        } else {
            String text = String.valueOf(value);
            int length = Math.min(text.length(), limit - out.length());
            out.append(text, 0, length);
            return length == text.length();
        }

        if (out.length() == limit) {
            return false;
        }
        var iterator = items.iterator();
        boolean first = true;
        while (iterator.hasNext()) {
            if (first == false) {
                appendContext(out, ", ", limit);
                if (out.length() == limit) {
                    return false;
                }
            }
            if (appendContext(out, iterator.next(), limit) == false || out.length() == limit) {
                return false;
            }
            first = false;
        }
        return appendContext(out, closing, limit);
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
