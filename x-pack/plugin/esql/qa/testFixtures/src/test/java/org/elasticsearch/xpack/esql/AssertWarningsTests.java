/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.hamcrest.Matchers.containsString;

public class AssertWarningsTests extends ESTestCase {

    /** Small responses should retain the usual map and list formatting. */
    public void testContextMessage() {
        var assertion = new AssertWarnings.NoWarnings();
        assertEquals("", assertion.contextMessage(null));
        var response = Map.of("values", List.of(List.of(1, "a"), List.of(), Map.of()));
        assertEquals("Context: {values=[[1, a], [], {}]}\n", assertion.contextMessage(response));
    }

    /** A closing delimiter that fits exactly must not trigger the truncation marker. */
    public void testContextMessageAtLimit() {
        var assertion = new AssertWarnings.NoWarnings();
        String value = "x".repeat(1000 - "Context: []".length());
        assertEquals("Context: [" + value + "]\n", assertion.contextMessage(List.of(value)));
        assertEquals("Context: [" + value + "x...(truncated)\n", assertion.contextMessage(List.of(value + "x")));
        assertEquals("Context: [" + value + ",...(truncated)\n", assertion.contextMessage(List.of(value, "next")));
    }

    /** A large first row must leave the warning visible without rendering later rows. */
    public void testUnexpectedWarningStopsRenderingAfterLimit() {
        Object unseen = new Object() {
            @Override
            public String toString() {
                throw new AssertionError("rendered the second row");
            }
        };
        var response = Map.of("values", List.of(List.of("x".repeat(2000)), List.of(unseen)));
        AssertionError e = expectThrows(
            AssertionError.class,
            () -> new AssertWarnings.AllowedRegexes(List.of()).assertWarnings(List.of("bad value"), response)
        );
        String prefix = "Context: {values=[[";
        assertEquals(prefix + "x".repeat(1000 - prefix.length()) + "...(truncated)\nUnexpected warning: bad value", e.getMessage());
    }

    /**
     * The context is the whole query response. Rendering it for every allowed warning ran the generative tests out of heap,
     * so it may only be rendered for an unexpected warning.
     */
    public void testAllowedRegexesDoesNotRenderContextForAllowedWarnings() {
        Object context = new Object() {
            @Override
            public String toString() {
                throw new AssertionError("context rendered for allowed warnings");
            }
        };
        new AssertWarnings.AllowedRegexes(List.of(Pattern.compile(".*"))).assertWarnings(List.of("a", "b"), context);
    }

    public void testAllowedRegexesReportsUnexpectedWarningWithContext() {
        AssertionError e = expectThrows(
            AssertionError.class,
            () -> new AssertWarnings.AllowedRegexes(List.of(Pattern.compile("a"))).assertWarnings(List.of("a", "b"), "the response")
        );
        assertThat(e.getMessage(), containsString("Context: the response"));
        assertThat(e.getMessage(), containsString("Unexpected warning: b"));
    }
}
