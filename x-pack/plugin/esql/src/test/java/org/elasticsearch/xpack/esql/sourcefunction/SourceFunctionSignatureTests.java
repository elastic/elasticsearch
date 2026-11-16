/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.parser.ParsingException;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.name;
import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.namedValues;
import static org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionSignature.optional;
import static org.hamcrest.Matchers.containsString;

/**
 * The shared shape check, exercised directly rather than through a query.
 * <p>
 * Not through the parser, because the parser leaves a call unresolved, as it does a scalar function's: the shape
 * is checked where the call is resolved. Asserting it here keeps the cases and drops the query.
 */
public class SourceFunctionSignatureTests extends ESTestCase {

    private static final SourceFunctionSignature DATASET_LIKE = SourceFunctionSignature.of(
        name("data source"),
        name("resource"),
        optional(namedValues("options"))
    );

    private static SourceFunctionInvocation call(SourceFunctionArgument... arguments) {
        return new SourceFunctionInvocation(Source.EMPTY, "thing", List.of(arguments));
    }

    private static SourceFunctionArgument aName() {
        return new SourceFunctionArgument.Name(Source.EMPTY, randomAlphaOfLength(6));
    }

    private static SourceFunctionArgument aMap() {
        return new SourceFunctionArgument.NamedValues(Source.EMPTY, Map.of("k", "v"));
    }

    public void testRequiredArgumentMissing() {
        ParsingException e = expectThrows(ParsingException.class, () -> DATASET_LIKE.check(call(aName())));
        assertThat(e.getMessage(), containsString("[thing] takes [data source, resource, [options]], found [1]"));
    }

    public void testOptionalArgumentMayBeOmitted() {
        DATASET_LIKE.check(call(aName(), aName()));
    }

    public void testOptionalArgumentMayBeGiven() {
        DATASET_LIKE.check(call(aName(), aName(), aMap()));
    }

    public void testTooManyArguments() {
        ParsingException e = expectThrows(ParsingException.class, () -> DATASET_LIKE.check(call(aName(), aName(), aName(), aMap())));
        assertThat(e.getMessage(), containsString("[thing] takes [data source, resource, [options]], found [4]"));
    }

    public void testKindIsCheckedPerPosition() {
        ParsingException e = expectThrows(ParsingException.class, () -> DATASET_LIKE.check(call(aName(), aName(), aName())));
        assertThat(e.getMessage(), containsString("[thing] expects a {...} for [options]"));
    }

    public void testANameWhereAMapIsGiven() {
        ParsingException e = expectThrows(ParsingException.class, () -> DATASET_LIKE.check(call(aMap(), aName())));
        assertThat(e.getMessage(), containsString("[thing] expects a name for [data source]"));
    }

    public void testNoArgumentsAtAll() {
        SourceFunctionSignature none = SourceFunctionSignature.of();
        none.check(call());
        ParsingException e = expectThrows(ParsingException.class, () -> none.check(call(aName())));
        assertThat(e.getMessage(), containsString("[thing] takes no arguments, found [1]"));
    }

    /**
     * The one declaration guard, a shape no call could satisfy. Thrown rather than asserted, so it holds in
     * production, which is the only place a mis-declared function would otherwise surface.
     */
    public void testARequiredArgumentCannotFollowAnOptionalOne() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> SourceFunctionSignature.of(
                SourceFunctionSignature.optional(SourceFunctionSignature.name("first")),
                SourceFunctionSignature.name("second")
            )
        );
        assertThat(e.getMessage(), containsString("required argument [second] follows an optional one"));
    }

}
