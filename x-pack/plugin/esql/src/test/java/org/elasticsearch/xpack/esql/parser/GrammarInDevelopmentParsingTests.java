/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class GrammarInDevelopmentParsingTests extends ESTestCase {

    public void testDevelopmentInline() throws Exception {
        LogicalPlan plan = parser().parseQuery("row a = 1 | inline stats b = min(a) by c, d.e");
        assertNotNull(plan);
    }

    public void testDevelopmentLookup() throws Exception {
        parse("row a = 1 | lookup_\uD83D\uDC14 \"foo\" on j", "lookup_\uD83D\uDC14");
    }

    public void testDevelopmentSubqueryJoin() throws Exception {
        parse("row a = 1 | left outer join (row b = 2) on b", "left");
        parse("row a = 1 | inner join (row b = 2) on b", "inner");
    }

    public void testDevelopmentMatch() throws Exception {
        parse("row a = 1 | match foo", "match");
    }

    public void testDevelopmentInto() throws Exception {
        parse("row a = 1 | into foo", "into");
    }

    public void testDevelopmentNestedExpand() throws Exception {
        parse("row a = 1 | nested_expand items", "nested_expand");
    }

    public void testDevelopmentLambda() throws Exception {
        // outside of dev mode, `->` lexes as ARROW but the lambda parser rule is predicate-guarded
        expectThrows(ParsingException.class, () -> parser().parseQuery("row a = 1 | eval b = invoke(a, x -> x)"));
    }

    public void testNestedExpandParsesOnAReleaseParserWhenNestedIsEnabled() {
        LogicalPlan plan = parser(false, true).parseQuery("row a = 1 | nested_expand items");
        assertThat(plan, instanceOf(NestedExpand.class));
    }

    public void testNestedExpandIsRejectedOnADevParserWhenNestedIsDisabled() {
        ParsingException pe = expectThrows(ParsingException.class, () -> parser(true, false).parseQuery("row a = 1 | nested_expand items"));
        assertThat(pe.getMessage(), containsString("mismatched input 'nested_expand'"));
    }

    public void testNestedExpandIsRejectedOnAReleaseParserWhenNestedIsDisabled() {
        ParsingException pe = expectThrows(
            ParsingException.class,
            () -> parser(false, false).parseQuery("row a = 1 | nested_expand items")
        );
        assertThat(pe.getMessage(), containsString("mismatched input 'nested_expand'"));
        assertThat(pe.getMessage(), not(containsString("DEV_")));
    }

    public void testEnablingNestedOnAReleaseParserDoesNotOpenOtherDevelopmentGrammar() {
        EsqlParser parser = parser(false, true);
        ParsingException into = expectThrows(ParsingException.class, () -> parser.parseQuery("row a = 1 | into foo"));
        assertThat(into.getMessage(), containsString("mismatched input 'into'"));
        expectThrows(ParsingException.class, () -> parser.parseQuery("row a = 1 | eval b = invoke(a, x -> x)"));
    }

    public void testSyntaxErrorOffersNestedExpandOnlyWhenNestedIsEnabled() {
        for (boolean isDevVersion : new boolean[] { true, false }) {
            String enabled = syntaxError(parser(isDevVersion, true));
            assertThat(enabled, containsString("'nested_expand'"));
            assertThat(enabled, not(containsString("DEV_NESTED_EXPAND")));

            String disabled = syntaxError(parser(isDevVersion, false));
            assertThat(disabled, not(containsString("nested_expand")));
            assertThat(disabled, not(containsString("NESTED_EXPAND")));
        }
    }

    private static String syntaxError(EsqlParser parser) {
        return expectThrows(ParsingException.class, () -> parser.parseQuery("row a = 1 | not_a_command")).getMessage();
    }

    private static EsqlParser parser(boolean isDevVersion, boolean nestedEnabled) {
        return new EsqlParser(new EsqlConfig(isDevVersion, nestedEnabled, TEST_FUNCTION_REGISTRY));
    }

    void parse(String query, String errorMessage) {
        ParsingException pe = expectThrows(ParsingException.class, () -> parser().parseQuery(query));
        assertThat(pe.getMessage(), containsString("mismatched input '" + errorMessage + "'"));
        // check the parser eliminated the DEV_ tokens from the message
        assertThat(pe.getMessage(), not(containsString("DEV_")));
    }

    private EsqlParser parser() {
        assumeTrue(" requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());

        // manually disable dev mode (make it production)
        EsqlConfig config = new EsqlConfig(false, TEST_FUNCTION_REGISTRY);
        return new EsqlParser(config);
    }
}
