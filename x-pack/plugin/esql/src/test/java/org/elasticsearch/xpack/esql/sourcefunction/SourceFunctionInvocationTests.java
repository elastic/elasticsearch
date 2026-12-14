/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * What an invocation answers about its arguments, and what it says about itself when something logs one. A record's
 * generated {@code toString} would render every argument, and an argument can be a definition carrying a credential.
 */
public class SourceFunctionInvocationTests extends ESTestCase {

    private static final String SECRET = "AKIAIOSFODNN7EXAMPLE";

    private static SourceFunctionInvocation callCarryingASecret() {
        return new SourceFunctionInvocation(
            Source.EMPTY,
            "somefunc",
            List.of(
                new SourceFunctionArgument.Value(Source.EMPTY, DataType.KEYWORD, "a_name"),
                new SourceFunctionArgument.NamedValues(Source.EMPTY, Map.of("token", SECRET))
            )
        );
    }

    public void testToStringCarriesTheNameAndACountRatherThanTheArguments() {
        SourceFunctionInvocation call = callCarryingASecret();

        assertThat(call.toString(), equalTo("SourceFunctionInvocation[name=somefunc, arguments=2]"));
        assertThat(call.toString(), not(containsString(SECRET)));
        assertThat(call.toString(), not(containsString("a_name")));
    }

    /**
     * A position declared with {@link SourceFunctionSignature#either} can hold either kind, so each accessor answers
     * for the kind it reads and {@code null} for the other, rather than casting.
     */
    public void testEachAccessorAnswersOnlyForItsOwnKind() {
        SourceFunctionInvocation call = callCarryingASecret();

        assertThat(call.string(0), equalTo("a_name"));
        assertThat(call.namedValues(0), nullValue());
        assertThat(call.namedValues(1), equalTo(Map.of("token", SECRET)));
        assertThat(call.string(1), nullValue());
        assertThat(call.string(2), nullValue());
        assertThat(call.namedValues(2), nullValue());
        assertThat(call.string(-1), nullValue());
        assertThat(call.namedValues(-1), nullValue());

        SourceFunctionInvocation number = new SourceFunctionInvocation(
            Source.EMPTY,
            "f",
            List.of(new SourceFunctionArgument.Value(Source.EMPTY, DataType.INTEGER, 1))
        );
        assertThat(number.string(0), nullValue());
    }
}
