/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Row;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * Triple-quoted string literals are raw and may span several lines, while regular quoted strings may not.
 */
public class MultilineTripleQuotedStringTests extends AbstractStatementParserTests {

    private static final String QUOTES = "\"\"\"";

    private void assertRowValue(String query, String expected) {
        LogicalPlan plan = query(query);
        Row row = as(plan, Row.class);
        Alias alias = as(row.fields().getFirst(), Alias.class);
        Literal literal = as(alias.child(), Literal.class);
        assertThat(literal.value(), equalTo(new BytesRef(expected)));
    }

    public void testNewlineInTripleQuotedString() {
        assertRowValue("ROW x = " + QUOTES + "line one\nline two" + QUOTES, "line one\nline two");
    }

    public void testCarriageReturnNewlineInTripleQuotedString() {
        assertRowValue("ROW x = " + QUOTES + "line one\r\nline two" + QUOTES, "line one\r\nline two");
    }

    public void testBackslashesAndQuotesStayRawAcrossLines() {
        assertRowValue("ROW x = " + QUOTES + "a\\n\n\"b\"\n" + QUOTES, "a\\n\n\"b\"\n");
    }

    public void testWindowsLineEndingsBetweenCommands() {
        assertThat(
            query("ROW x = 1\r\n| EVAL y = " + QUOTES + "a\r\nb" + QUOTES + "\r\n| KEEP y\r\n").toString(),
            containsString("a\r\nb")
        );
    }

    public void testRegularStringsStillRejectRawNewlines() {
        expectError("ROW x = \"line one\nline two\"", "token recognition error at: '\"line one\\n'");
        expectError("ROW x = \"line one\r\nline two\"", "token recognition error at: '\"line one\\r'");
    }

    public void testNewlineInTripleQuotedIndexNameRejected() {
        expectError("FROM " + QUOTES + "a\nb" + QUOTES, "Names must not contain line breaks");
        expectError("FROM a, " + QUOTES + "b\r\nc" + QUOTES, "Names must not contain line breaks");
    }

    public void testNewlineInTripleQuotedNameRejectedInAllPositions() {
        String lf = QUOTES + "a\nb" + QUOTES;
        String crlf = QUOTES + "a\r\nb" + QUOTES;
        for (String name : new String[] { lf, crlf }) {
            String msg = "Names must not contain line breaks";
            expectError("FROM " + name + ", c", msg);
            expectError("FROM c, " + name + " METADATA _id", msg);
            expectError("FROM a | ENRICH " + name + " ON x", msg);
            expectError("FROM a | LOOKUP JOIN " + name + " ON j", msg);
            expectError("PROMQL index=" + name + " step=5m avg(foo)", msg);
        }
    }

    public void testLongTripleQuotedNameIsTruncatedInError() {
        String name = QUOTES + "x".repeat(10_000) + "\ny" + QUOTES;
        ParsingException e = expectThrows(ParsingException.class, () -> query("FROM " + name));
        assertThat(e.getMessage(), containsString("Names must not contain line breaks, found [" + QUOTES + "xxx"));
        assertThat(e.getMessage(), containsString("...]"));
        assertThat(e.getMessage().length(), lessThan(200));
    }

    public void testLineBreaksEscapedInNameError() {
        expectError("FROM " + QUOTES + "a\r\nb" + QUOTES, "found [\"\"\"a\\r\\nb\"\"\"]");
    }

    public void testQuotedPolicyNamesAreUnquoted() {
        for (String quoted : new String[] { "\"p\"", QUOTES + "p" + QUOTES, "\"_remote:p\"", QUOTES + "_remote:p" + QUOTES }) {
            Enrich enrich = as(query("FROM a | ENRICH " + quoted), Enrich.class);
            assertThat(enrich.policyName().fold(FoldContext.small()), equalTo(new BytesRef("p")));
            assertThat(enrich.mode(), equalTo(quoted.contains("_remote") ? Enrich.Mode.REMOTE : Enrich.Mode.ANY));
        }
    }

    public void testNewlineInTripleQuotedPolicyNameRejected() {
        expectError("FROM a | ENRICH " + QUOTES + "p\nq" + QUOTES, "Names must not contain line breaks");
    }

    public void testNewlineInTripleQuotedLookupJoinNameRejected() {
        expectError("FROM a | LOOKUP JOIN " + QUOTES + "b\nc" + QUOTES + " ON j", "Names must not contain line breaks");
    }

    public void testUnterminatedTripleQuoteOverSeveralLines() {
        // The error quotes only a short prefix, not the rest of the query, even though the string could run to the end
        expectError("ROW x = " + QUOTES + "a\n| LIMIT 1\nROW y = 2", "line 1:11: token recognition error at: '\"a\\n'");
    }

    public void testTripleQuotedStringRunsToNextTripleQuote() {
        // A stray triple quote now swallows the lines up to the next triple quote
        expectError("ROW x = " + QUOTES + "a\n| LIMIT 1\n" + QUOTES + " b", "extraneous input 'b'");
    }
}
