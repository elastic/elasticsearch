/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class QueryStringFieldsTests extends ESTestCase {

    public void testReadsEachFieldInSortedOrder() {
        assertThat(
            QueryStringFields.of("NESTED_EXPAND", qstr("items.tag:x AND (items.note:y OR items.qty:[1 TO 2]) AND NOT items.flag:true")),
            contains("items.flag", "items.note", "items.qty", "items.tag")
        );
    }

    public void testReadsAFieldOnceHoweverOftenItIsNamed() {
        assertThat(QueryStringFields.of("NESTED_EXPAND", qstr("items.note:a OR items.note:b")), contains("items.note"));
    }

    public void testReadsTheFieldOfAnExistsQuery() {
        assertThat(QueryStringFields.of("NESTED_EXPAND", qstr("_exists_:items.note")), contains("items.note"));
    }

    public void testReadsTheDefaultFieldOptionForATermWithoutAField() {
        assertThat(QueryStringFields.of("NESTED_EXPAND", qstr("hello", options("default_field", "items.note"))), contains("items.note"));
    }

    public void testDoesNotReadAnAnalyzerOptionAsAField() {
        assertThat(
            QueryStringFields.of("NESTED_EXPAND", qstr("items.note:hello", options("analyzer", "not_registered"))),
            contains("items.note")
        );
    }

    public void testRefusesATermWithoutAField() {
        assertRefused(qstr("hello"), "NESTED_EXPAND requires QSTR to name each nested field it searches");
        assertRefused(qstr("items.note:a OR hello"), "NESTED_EXPAND requires QSTR to name each nested field it searches");
    }

    public void testRefusesAFieldPattern() {
        assertRefused(qstr("items.\\*:a"), "NESTED_EXPAND requires QSTR to name each nested field it searches");
    }

    public void testRefusesADefaultFieldPattern() {
        assertRefused(qstr("hello", options("default_field", "items.*")), "NESTED_EXPAND requires QSTR to name each nested field");
    }

    public void testRefusesAQuoteFieldSuffix() {
        assertRefused(
            qstr("items.note:\"a b\"", options("quote_field_suffix", ".exact")),
            "NESTED_EXPAND does not support [quote_field_suffix] in QSTR"
        );
    }

    public void testRefusesAQueryThatDoesNotParse() {
        assertRefused(qstr("items.note:(a"), "NESTED_EXPAND cannot read the fields of QSTR [items.note:(a]");
    }

    public void testRefusesAQueryThatIsNotConstant() {
        QueryString query = new QueryString(Source.EMPTY, new UnresolvedAttribute(Source.EMPTY, "q"), null, TEST_CFG);
        assertRefused(query, "NESTED_EXPAND requires a constant query in QSTR");
    }

    public void testRefusesANullQuery() {
        QueryString query = new QueryString(Source.EMPTY, Literal.NULL, null, TEST_CFG);
        assertRefused(query, "Query value cannot be null");
    }

    public void testNamesTheCommandInTheError() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> QueryStringFields.of("NESTED_ANY", qstr("hello")));
        assertThat(e.getMessage(), equalTo("NESTED_ANY requires QSTR to name each nested field it searches"));
    }

    private static void assertRefused(QueryString query, String message) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> QueryStringFields.of("NESTED_EXPAND", query));
        assertThat(e.getMessage(), containsString(message));
    }

    private static QueryString qstr(String query) {
        return qstr(query, null);
    }

    private static QueryString qstr(String query, MapExpression options) {
        return new QueryString(Source.EMPTY, Literal.keyword(Source.EMPTY, query), options, TEST_CFG);
    }

    private static MapExpression options(String name, String value) {
        List<Expression> entries = List.of(Literal.keyword(Source.EMPTY, name), Literal.keyword(Source.EMPTY, value));
        return new MapExpression(Source.EMPTY, entries);
    }
}
