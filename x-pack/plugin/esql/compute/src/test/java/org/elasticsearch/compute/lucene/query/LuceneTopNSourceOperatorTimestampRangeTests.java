/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.querydsl.query.SingleValueMatchQuery;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.lucene.queries.SortFieldRange;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A filter on the timestamp reaches the operator as a range and a check that the timestamp has one value. The check is not a
 * filter for the sort, because it reads only segments where every document has one value.
 */
public class LuceneTopNSourceOperatorTimestampRangeTests extends ESTestCase {

    private static Query singleValue(String field) {
        IndexFieldData<?> fieldData = mock(IndexFieldData.class);
        when(fieldData.getFieldName()).thenReturn(field);
        return new SingleValueMatchQuery(fieldData, QueryWarnings.EMIT, new TestWarningsSource("test"), "single-value function");
    }

    private static Query range(String field, long lower, long upper) {
        return SortedNumericDocValuesField.newSlowRangeQuery(field, lower, upper);
    }

    public void testRangeWithSingleValueCheck() {
        Query query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER)
            .add(singleValue("@timestamp"), Occur.FILTER)
            .build();
        assertThat(LuceneTopNSourceOperator.timestampRange(query), equalTo(new SortFieldRange(10, 20)));
    }

    public void testSingleValueCheckOfAnotherField() {
        Query query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER)
            .add(singleValue("other"), Occur.FILTER)
            .build();
        assertThat(LuceneTopNSourceOperator.timestampRange(query), nullValue());
    }

    public void testAnotherFilter() {
        Query query = new BooleanQuery.Builder().add(range("@timestamp", 10, 20), Occur.FILTER)
            .add(singleValue("@timestamp"), Occur.FILTER)
            .add(new TermQuery(new Term("status", "200")), Occur.FILTER)
            .build();
        assertThat(LuceneTopNSourceOperator.timestampRange(query), nullValue());
    }

    public void testRangeOnAnotherField() {
        Query query = new BooleanQuery.Builder().add(range("other", 10, 20), Occur.FILTER).add(singleValue("other"), Occur.FILTER).build();
        assertThat(LuceneTopNSourceOperator.timestampRange(query), nullValue());
    }
}
