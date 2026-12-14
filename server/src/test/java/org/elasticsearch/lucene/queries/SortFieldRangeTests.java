/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class SortFieldRangeTests extends ESTestCase {

    private static Query range(String field, long lower, long upper) {
        return NumericDocValuesField.newSlowRangeQuery(field, lower, upper);
    }

    public void testRangeOnTheField() {
        Query query = range("@timestamp", 10, 20);
        assertThat(SortFieldRange.exact(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
        assertThat(SortFieldRange.required(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
    }

    public void testRangeOnAnotherField() {
        Query query = range("other", 10, 20);
        assertThat(SortFieldRange.exact(query, "@timestamp"), nullValue());
        assertThat(SortFieldRange.required(query, "@timestamp"), nullValue());
    }

    public void testMatchAll() {
        assertThat(SortFieldRange.exact(Queries.ALL_DOCS_INSTANCE, "@timestamp"), equalTo(SortFieldRange.ALL));
        // A match-all query requires no range
        assertThat(SortFieldRange.required(Queries.ALL_DOCS_INSTANCE, "@timestamp"), nullValue());
    }

    public void testWrappers() {
        Query query = new ConstantScoreQuery(new BoostQuery(range("@timestamp", 10, 20), 2f));
        assertThat(SortFieldRange.exact(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
        assertThat(SortFieldRange.required(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
    }

    public void testRequiredClausesAreIntersected() {
        BooleanQuery query = new BooleanQuery.Builder().add(range("@timestamp", 10, 30), Occur.FILTER)
            .add(range("@timestamp", 20, 40), Occur.MUST)
            .build();
        assertThat(SortFieldRange.exact(query, "@timestamp"), equalTo(new SortFieldRange(20, 30)));
        assertThat(SortFieldRange.required(query, "@timestamp"), equalTo(new SortFieldRange(20, 30)));
    }

    /** A clause on another field means that the range holds more documents than match, so the match is not exact. */
    public void testAnotherRequiredClause() {
        BooleanQuery query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER)
            .add(new TermQuery(new Term("status", "200")), Occur.FILTER)
            .build();
        assertThat(SortFieldRange.exact(query, "@timestamp"), nullValue());
        assertThat(SortFieldRange.required(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
    }

    public void testOptionalAndNegatedClauses() {
        for (Occur occur : new Occur[] { Occur.SHOULD, Occur.MUST_NOT }) {
            BooleanQuery query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER)
                .add(range("@timestamp", 12, 14), occur)
                .build();
            assertThat(occur.name(), SortFieldRange.exact(query, "@timestamp"), nullValue());
        }
        BooleanQuery onlyOptional = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.SHOULD).build();
        assertThat(SortFieldRange.exact(onlyOptional, "@timestamp"), nullValue());
        assertThat(SortFieldRange.required(onlyOptional, "@timestamp"), nullValue());
    }

    public void testEmptyBooleanQuery() {
        assertThat(SortFieldRange.exact(new BooleanQuery.Builder().build(), "@timestamp"), nullValue());
    }

    /** A field exists query matches the documents that have a value, which is what a range of every value is. */
    public void testFieldExists() {
        assertThat(SortFieldRange.exact(new FieldExistsQuery("@timestamp"), "@timestamp"), equalTo(SortFieldRange.ALL));
        assertThat(SortFieldRange.exact(new FieldExistsQuery("other"), "@timestamp"), nullValue());
        BooleanQuery query = new BooleanQuery.Builder().add(new FieldExistsQuery("@timestamp"), Occur.FILTER)
            .add(range("@timestamp", 10, 20), Occur.FILTER)
            .build();
        assertThat(SortFieldRange.exact(query, "@timestamp"), equalTo(new SortFieldRange(10, 20)));
    }

    /** The caller can say that a clause does not remove any document that it cares about. */
    public void testClausesThatDoNotFilter() {
        Query noop = new TermQuery(new Term("noop", "x"));
        BooleanQuery query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER).add(noop, Occur.FILTER).build();
        assertThat(SortFieldRange.exact(query, "@timestamp"), nullValue());
        assertThat(SortFieldRange.exact(query, "@timestamp", noop::equals), equalTo(new SortFieldRange(10, 20)));
        assertThat(SortFieldRange.exact(noop, "@timestamp", noop::equals), equalTo(SortFieldRange.ALL));
        // Only for a required clause
        BooleanQuery optional = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER).add(noop, Occur.SHOULD).build();
        assertThat(SortFieldRange.exact(optional, "@timestamp", noop::equals), nullValue());
    }

    public void testOtherQueries() {
        assertThat(SortFieldRange.exact(Queries.NO_DOCS_INSTANCE, "@timestamp"), nullValue());
        assertThat(SortFieldRange.exact(new TermQuery(new Term("@timestamp", "1")), "@timestamp"), nullValue());
    }
}
