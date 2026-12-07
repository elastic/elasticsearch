/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * A {@code {...}} argument is where a credential arrives, so its own {@code toString} has to render the keys and
 * nothing else — and the keys sorted, or the same bad input reads differently from one run to the next.
 */
public class SourceFunctionArgumentTests extends ESTestCase {

    private static final String SECRET = "AKIAIOSFODNN7EXAMPLE";

    public void testNamedValuesRendersItsKeysSortedAndNoValues() {
        SourceFunctionArgument.NamedValues values = new SourceFunctionArgument.NamedValues(
            Source.EMPTY,
            Map.of("secret_key", SECRET, "token", SECRET, "mode", "fast")
        );

        assertThat(values.toString(), equalTo("NamedValues[mode, secret_key, token]"));
        assertThat(values.toString(), not(containsString(SECRET)));
    }

    /** The written order is what a diagnostic listing keys reports, so the copy has to keep it. */
    public void testNamedValuesKeepsTheWrittenOrderOfItsKeys() {
        Map<String, Object> written = new LinkedHashMap<>();
        written.put("key", "some/value");
        written.put("mode", "fast");
        written.put("token", SECRET);

        SourceFunctionArgument.NamedValues values = new SourceFunctionArgument.NamedValues(Source.EMPTY, written);

        assertThat(values.values().keySet(), contains("key", "mode", "token"));
    }
}
