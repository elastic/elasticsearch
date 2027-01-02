/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;

/**
 * The value of the column of a nested parent where the csv tests do not reach: what {@code INTO} writes of a query that has one, the
 * columns of a merge with {@code load_all}, and nested objects none of whose fields a query can read.
 */
public class NestedValueIT extends AbstractEsqlIntegTestCase {
    private static final String DESTINATION = "nv_dst";

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void createIndices() {
        assumeTrue("NESTED needs the nested feature flag", EsqlCapabilities.Cap.NESTED_COLLECTION_VALUE.isEnabled());
        createMapped("nv_items", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"qty": {"type": "long"}}}}}""");
        add("nv_items", """
            {"id": "a", "items": [{"qty": 1}, {"qty": 2}]}""");
        add("nv_items", """
            {"id": "a", "items": [{"qty": 3}]}""");
        createMapped("nv_binary", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"data": {"type": "binary"}}}}}""");
        add("nv_binary", """
            {"id": "two", "items": [{"data": "YQ=="}, {"data": "Yg=="}]}""");
        add("nv_binary", """
            {"id": "none"}""");
    }

    public void testObjectsWithoutAReadableFieldAreEmptyObjects() {
        assertThat(
            values("FROM nv_binary | EVAL hit = NESTED_ANY(items, true) | SORT id | KEEP id, items"),
            equalTo(List.of(Arrays.asList("none", null), List.of("two", "[{},{}]")))
        );
    }

    public void testAMergeHoldsTheValueWithLoadAll() {
        for (String query : List.of(
            "FROM nv_items | WHERE NESTED_ANY(items.qty > 2) | FORK (WHERE true) (WHERE false)",
            "FROM (FROM nv_items | WHERE NESTED_ANY(items.qty > 2)), (FROM nv_items | WHERE false)"
        )) {
            try (EsqlQueryResponse response = run("SET unmapped_fields=\"load_all\"; " + query)) {
                int items = response.columns().stream().map(ColumnInfoImpl::name).toList().indexOf("items");
                assertThat(query, getValuesList(response).stream().map(row -> row.get(items)).toList(), equalTo(List.of("[{\"qty\":3}]")));
            }
        }
    }

    public void testIntoLeavesOutACopy() {
        for (String query : List.of(
            "FROM nv_items | NESTED_EXPAND items | EVAL o = items | KEEP id, o",
            "FROM nv_items | WHERE NESTED_ANY(items.qty > 0) | RENAME items AS o | KEEP id, o"
        )) {
            int rows = values(query).size();
            assertThat(query, written(query), equalTo(Collections.nCopies(rows, Map.of("id", "a"))));
        }
    }

    public void testIntoWritesTheRowsThatDedupKeepsForTheirNestedObjects() {
        List<Map<String, Object>> written = written("FROM nv_items | WHERE NESTED_ANY(items.qty > 0) | KEEP id, items | DEDUP");
        assertThat(written, containsInAnyOrder(Map.of("id", "a"), Map.of("id", "a")));
    }

    public void testIntoWritesAnEmptyDocumentForARowOfNestedObjectsOnly() {
        assertThat(written("FROM nv_items | WHERE NESTED_ANY(items.qty > 0) | KEEP items"), equalTo(List.of(Map.of(), Map.of())));
    }

    /** The documents that {@code query} writes with {@code INTO}. */
    private List<Map<String, Object>> written(String query) {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        createMapped(DESTINATION, "{\"properties\": {\"id\": {\"type\": \"keyword\"}}}");
        try {
            run(query + " | INTO " + DESTINATION).close();
            refresh(DESTINATION);
            List<Map<String, Object>> documents = new ArrayList<>();
            assertResponse(prepareSearch(DESTINATION).setSize(100), response -> {
                for (SearchHit hit : response.getHits()) {
                    documents.add(hit.getSourceAsMap());
                }
            });
            return documents;
        } finally {
            assertAcked(indicesAdmin().prepareDelete(DESTINATION));
        }
    }

    private List<List<Object>> values(String query) {
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response);
        }
    }

    private void createMapped(String index, String mapping) {
        assertAcked(prepareCreate(index).setMapping(mapping));
    }

    private void add(String index, String source) {
        prepareIndex(index).setSource(source, XContentType.JSON).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
    }
}
