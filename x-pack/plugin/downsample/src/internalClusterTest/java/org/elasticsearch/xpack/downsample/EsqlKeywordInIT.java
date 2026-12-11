/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

/**
 * Regression test: a keyword {@code IN} must not need the {@code mapper-version} classes. This module loads
 * {@code EsqlPlugin} on a flat test classpath that deliberately does not contain {@code mapper-version}.
 */
// The EVAL makes the IN non-pushable to Lucene so the compute-engine evaluator (not a terms query) is exercised.
public class EsqlKeywordInIT extends DownsamplingIntegTestCase {

    public void testKeywordIn() {
        assertAcked(prepareCreate("kw-index").setMapping("k", "type=keyword"));
        client().prepareBulk()
            .add(client().prepareIndex("kw-index").setSource("k", "a"))
            .add(client().prepareIndex("kw-index").setSource("k", "b"))
            .add(client().prepareIndex("kw-index").setSource("k", "c"))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();

        assertThat(keywords("FROM kw-index | EVAL e = CONCAT(k, \"\") | WHERE e IN (\"a\", \"b\") | KEEP k"), containsInAnyOrder("a", "b"));
        assertThat(keywords("FROM kw-index | EVAL e = CONCAT(k, \"\") | WHERE e NOT IN (\"a\", \"b\") | KEEP k"), containsInAnyOrder("c"));
        assertThat(keywords("FROM kw-index | EVAL e = CONCAT(k, \"\") | WHERE e IN (\"x\", \"y\") | KEEP k"), empty());
    }

    private static List<String> keywords(String query) {
        try (var resp = client().execute(EsqlQueryAction.INSTANCE, new EsqlQueryRequest().query(query)).actionGet(30, TimeUnit.SECONDS)) {
            List<String> values = new ArrayList<>();
            resp.rows().forEach(row -> row.forEach(v -> values.add(v.toString())));
            return values;
        }
    }
}
