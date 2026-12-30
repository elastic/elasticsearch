/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.junit.Before;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} over several indices on several nodes, each with several shards: an index that maps
 * more child fields than another gives nulls where the other has none, one that does not map the nested field or maps it as an object
 * gives its parents no children, and a child field that the indices map as different types must be cast before it is used.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 3)
public class NestedMultiIndexIT extends AbstractEsqlIntegTestCase {
    @Before
    public void createIndices() {
        assumeTrue("NESTED needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        createMapped("mi_a", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
              "sku": {"type": "keyword"}, "qty": {"type": "long"}}}}}""");
        createMapped("mi_b", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {
              "sku": {"type": "keyword"}, "qty": {"type": "long"}, "color": {"type": "keyword"}}}}}""");
        createMapped("mi_c", """
            {"properties": {"id": {"type": "keyword"}}}""");
        index("mi_a", "a1", """
            {"id": "a1", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]}""");
        index("mi_a", "a2", """
            {"id": "a2"}""");
        index("mi_b", "b1", """
            {"id": "b1", "items": [{"sku": "c", "qty": 5, "color": "red"}]}""");
        index("mi_b", "b2", """
            {"id": "b2", "items": [{"sku": "a", "qty": 7, "color": "blue"}, {"sku": "d", "qty": 1}]}""");
        index("mi_c", "c1", """
            {"id": "c1"}""");
        refresh("mi_a", "mi_b", "mi_c");
    }

    public void testExpandGivesNullsWhereAnIndexMapsNoSuchChildField() {
        assertRows(
            "FROM mi_* | NESTED_EXPAND items | KEEP id, items.sku, items.qty, items.color | SORT id, items.sku",
            List.of(
                Arrays.asList("a1", "a", 1L, null),
                Arrays.asList("a1", "b", 2L, null),
                Arrays.asList("a2", null, null, null),
                Arrays.asList("b1", "c", 5L, "red"),
                Arrays.asList("b2", "a", 7L, "blue"),
                Arrays.asList("b2", "d", 1L, null),
                Arrays.asList("c1", null, null, null)
            )
        );
    }

    public void testExpandCountsEveryParentAndChildOfEveryIndex() {
        assertRows(
            "FROM mi_* | NESTED_EXPAND items | STATS rows = COUNT(*), skus = COUNT(items.sku), parents = COUNT_DISTINCT(id)",
            List.of(List.of(7L, 5L, 5L))
        );
    }

    public void testAnyOverAFieldEveryIndexMaps() {
        assertRows("FROM mi_* | WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id", List.of(List.of("a1"), List.of("b1"), List.of("b2")));
        assertRows("FROM mi_* | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > 5) | KEEP id", List.of(List.of("b2")));
    }

    public void testAnyOverAFieldOnlySomeIndicesMap() {
        assertRows("FROM mi_* | WHERE NESTED_ANY(items.color == \"blue\") | KEEP id", List.of(List.of("b2")));
        assertRows("FROM mi_* | WHERE NESTED_ANY(items.color == \"blue\" AND LENGTH(items.color) > 1) | KEEP id", List.of(List.of("b2")));
        assertRows(
            "FROM mi_* | EVAL hit = NESTED_ANY(items.color == \"blue\") | KEEP id, hit | SORT id",
            List.of(
                Arrays.asList("a1", null),
                Arrays.asList("a2", false),
                Arrays.asList("b1", false),
                Arrays.asList("b2", true),
                Arrays.asList("c1", false)
            )
        );
    }

    public void testEachIndexAnswersTheSameAsItDoesAlone() {
        for (String index : List.of("mi_a", "mi_b")) {
            String together = "FROM mi_* METADATA _index | WHERE _index == \""
                + index
                + "\" | NESTED_EXPAND items | KEEP id, items.sku | SORT id, items.sku";
            String alone = "FROM " + index + " | NESTED_EXPAND items | KEEP id, items.sku | SORT id, items.sku";
            assertThat(index, rows(together), equalTo(rows(alone)));
        }
    }

    public void testAnIndexThatMapsTheFieldAsAnObjectGivesItsParentsNoChildren() {
        createMapped("mi_object", """
            {"properties": {"id": {"type": "keyword"}, "items": {"properties": {"sku": {"type": "keyword"}, "qty": {"type": "long"}}}}}""");
        index("mi_object", "o1", """
            {"id": "o1", "items": {"sku": "z", "qty": 9}}""");
        refresh("mi_object");
        assertRows(
            "FROM mi_a,mi_object | NESTED_EXPAND items | KEEP id, items.sku, items.qty | SORT id, items.sku",
            List.of(
                Arrays.asList("a1", "a", 1L),
                Arrays.asList("a1", "b", 2L),
                Arrays.asList("a2", null, null),
                Arrays.asList("o1", null, null)
            )
        );
        assertRows("FROM mi_a,mi_object | WHERE NESTED_ANY(items.qty > 1) | KEEP id | SORT id", List.of(List.of("a1")));
        assertRows(
            "FROM mi_a,mi_object | KEEP id, items.sku, items.qty | SORT id",
            List.of(Arrays.asList("a1", null, null), Arrays.asList("a2", null, null), Arrays.asList("o1", "z", 9L))
        );
    }

    public void testAChildFieldMappedAsDifferentTypesCannotBeUsed() {
        createMapped("mi_typed", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"qty": {"type": "keyword"}}}}}""");
        index("mi_typed", "t1", """
            {"id": "t1", "items": [{"qty": "9"}]}""");
        refresh("mi_typed");
        try (EsqlQueryResponse response = run("FROM mi_a,mi_typed | NESTED_EXPAND items | KEEP id, items.qty | SORT id")) {
            assertThat(response.columns().get(1).outputType(), equalTo(DataType.UNSUPPORTED.outputType()));
            assertThat(
                getValuesList(response),
                equalTo(List.of(Arrays.asList("a1", null), Arrays.asList("a1", null), Arrays.asList("a2", null), Arrays.asList("t1", null)))
            );
        }
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM mi_a,mi_typed | NESTED_EXPAND items | WHERE items.qty > 1").close()
        );
        assertThat(e.getMessage(), containsString("Cannot use field [items.qty] due to ambiguities"));
    }

    public void testAChildFieldMappedAsDifferentTypesCanBeCast() {
        createMapped("mi_typed", """
            {"properties": {"id": {"type": "keyword"}, "items": {"type": "nested", "properties": {"qty": {"type": "keyword"}}}}}""");
        index("mi_typed", "t1", """
            {"id": "t1", "items": [{"qty": "9"}]}""");
        refresh("mi_typed");
        assertRows(
            "FROM mi_a,mi_typed | NESTED_EXPAND items | EVAL qty = items.qty::long | KEEP id, qty | SORT id, qty",
            List.of(Arrays.asList("a1", 1L), Arrays.asList("a1", 2L), Arrays.asList("a2", null), Arrays.asList("t1", 9L))
        );
    }

    private void createMapped(String index, String mapping) {
        Settings.Builder settings = Settings.builder().put("index.number_of_shards", randomIntBetween(2, 3));
        assertAcked(prepareCreate(index).setSettings(settings).setMapping(mapping));
    }

    private List<List<Object>> rows(String query) {
        try (EsqlQueryResponse response = run(query)) {
            return getValuesList(response);
        }
    }

    private void assertRows(String query, List<List<Object>> expected) {
        assertThat(query, rows(query), equalTo(expected));
    }
}
