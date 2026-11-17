/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.dataset.DatasetDefinitionValidator;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunction;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionArgument;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * What {@code DATASET(...)} accepts and refuses before anything is bound. The binding itself is
 * covered where the validator is ({@code InlineDefinitionValidationParityTests}) and where the node-side rebind is
 * ({@link DatasetConfigResolverTests}); nothing here needs a cluster.
 */
public class DatasetSourceFunctionTests extends ESTestCase {

    private static final DatasetSourceFunction FUNCTION = new DatasetSourceFunction(new DatasetDefinitionValidator(Map.of()));

    public void testTheShapeIsADataSourceAndADefinition() {
        assertThat(FUNCTION.signature().arguments().size(), equalTo(2));

        ParsingException tooFew = expectThrows(ParsingException.class, () -> FUNCTION.signature().check(call(string("s3"))));
        assertThat(tooFew.getMessage(), containsString("[dataset] takes [data source, definition], found [1]"));

        ParsingException tooMany = expectThrows(
            ParsingException.class,
            () -> FUNCTION.signature().check(call(string("s3"), string("s3://b/*.csv"), namedValues(Map.of())))
        );
        assertThat(tooMany.getMessage(), containsString("found [3]"));
    }

    /** The definition may be written either way, so both spellings pass the shape check. */
    public void testTheDefinitionIsAcceptedAsAResourceOrAsNamedValues() {
        FUNCTION.signature().check(call(string("s3"), string("s3://bucket/*.csv")));
        FUNCTION.signature().check(call(string("s3"), namedValues(Map.of("resource", "s3://bucket/*.csv"))));
    }

    /** The data source is never the {@code {...}}: the read has to know which source's credentials it uses. */
    public void testTheDataSourceMustBeAString() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> FUNCTION.signature().check(call(namedValues(Map.of()), string("s3://bucket/*.csv")))
        );
        assertThat(e.getMessage(), containsString("[dataset] expects a string for [data source]"));
    }

    /**
     * One data source, never a pattern, a list, an exclusion or a remote-prefixed name.
     * <p>
     * {@code ?} and a leading {@code /} are in the list because the predicate this shares with the dataset-name
     * check treats both as patterns, while {@code Regex.isSimpleMatchPattern}, the obvious predicate to reach for
     * here, tests {@code *} alone. Admitting one would leave the read singular by the reading node's later exact
     * lookup rather than by this check, which is where the user-facing diagnostic is.
     */
    public void testTheDataSourceIsOneRegisteredName() {
        for (String plural : List.of("", "*", "logs-*", "d?1", "/d1/", "a,b", "-a", "remote:a")) {
            SourceFunctionInvocation call = call(string(plural), string("s3://bucket/*.csv"));
            ParsingException e = expectThrows(ParsingException.class, () -> FUNCTION.validate(call));
            assertThat(e.getMessage(), containsString("[dataset] reads one data source, found [" + plural + "]"));
        }
    }

    /**
     * The security decision this function makes, pinned so that changing it is a visible edit here rather than a
     * silent one in the declaration. What enforces it is {@code SourceFunctionResolver}, which refuses a resolved
     * return from a function declaring the engine authorizes it; this asserts only which decision was made.
     */
    public void testTheEngineIsWhatAuthorizesTheRead() {
        assertThat(FUNCTION.authorization(), equalTo(SourceFunction.Authorization.ENGINE));
    }

    public void testAPlainDataSourceNamePasses() {
        FUNCTION.validate(call(string("s3_source"), string("s3://bucket/*.csv")));
    }

    private static SourceFunctionInvocation call(SourceFunctionArgument... arguments) {
        return new SourceFunctionInvocation(Source.EMPTY, DatasetSourceFunction.NAME, List.of(arguments));
    }

    private static SourceFunctionArgument string(String value) {
        return new SourceFunctionArgument.Value(Source.EMPTY, DataType.KEYWORD, value);
    }

    private static SourceFunctionArgument namedValues(Map<String, Object> values) {
        return new SourceFunctionArgument.NamedValues(Source.EMPTY, values);
    }
}
