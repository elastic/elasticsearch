/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;

import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.instanceOf;

public class QueryStringFieldRecorderTests extends ESTestCase {

    public void testRecordsEachFieldAQueryStringResolves() {
        Set<String> recorded = new TreeSet<>();
        new QueryStringFieldRecorder(recorded).toQuery(
            QueryBuilders.queryStringQuery("a.b:x AND (c:[1 TO 2] OR _exists_:d) AND e\\*:y").defaultField("f")
        );
        assertThat(recorded, contains("a.b", "c", "d", "e*"));
    }

    public void testResolvesAPatternToNoFields() {
        Set<String> recorded = new TreeSet<>();
        Query query = new QueryStringFieldRecorder(recorded).toQuery(QueryBuilders.queryStringQuery("a\\*:x").defaultField("f")).query();
        assertThat(query, instanceOf(MatchNoDocsQuery.class));
        assertThat(recorded, contains("a*"));
    }
}
