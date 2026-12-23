/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class IndexNestedFieldsTests extends ESTestCase {

    public void testNoCollectionHasNoChildren() {
        assertThat(IndexNestedFields.childResponses(List.of(index("a", field("id", "keyword"), field("obj", "object")))), anEmptyMap());
    }

    public void testTheChildrenOfACollectionAreNamedFromIt() {
        Map<String, List<FieldCapabilitiesIndexResponse>> children = IndexNestedFields.childResponses(
            List.of(
                index(
                    "a",
                    field("id", "keyword"),
                    field("items", "nested"),
                    field("items.sku", "keyword"),
                    field("items.parts", "nested"),
                    field("items.parts.pn", "keyword")
                )
            )
        );
        assertThat(children.keySet(), contains("items"));
        FieldCapabilitiesIndexResponse items = children.get("items").getFirst();
        assertThat(items.getIndexName(), equalTo("a"));
        assertThat(items.get().keySet(), containsInAnyOrder("sku", "parts", "parts.pn"));
        assertThat(items.get().get("parts.pn").name(), equalTo("parts.pn"));
    }

    /** A runtime field is defined at the root of the mapping whatever its name, so it is a field of the parent documents. */
    public void testARuntimeFieldIsNoChild() {
        Map<String, List<FieldCapabilitiesIndexResponse>> children = IndexNestedFields.childResponses(
            List.of(
                index(
                    "a",
                    field("items", "nested"),
                    field("items.sku", "keyword"),
                    new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build()
                )
            )
        );
        assertThat(children.get("items").getFirst().get().keySet(), contains("sku"));
    }

    /** Only the indices that nest the name hold children of it; another that maps it otherwise has none. */
    public void testOnlyTheIndicesThatNestTheNameHoldItsChildren() {
        Map<String, List<FieldCapabilitiesIndexResponse>> children = IndexNestedFields.childResponses(
            List.of(
                index("a", field("items", "nested"), field("items.sku", "keyword")),
                index("b", field("items", "object"), field("items.sku", "keyword"))
            )
        );
        assertThat(children.get("items").stream().map(FieldCapabilitiesIndexResponse::getIndexName).toList(), contains("a"));
    }

    public void testEveryIndexOfAMappingHoldsTheChildren() {
        List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            responses.add(response("idx" + i, "same-mapping", byName(field("items", "nested"), field("items.sku", "keyword"))));
        }
        List<FieldCapabilitiesIndexResponse> items = IndexNestedFields.childResponses(responses).get("items");
        assertThat(items.stream().map(FieldCapabilitiesIndexResponse::getIndexName).toList(), contains("idx0", "idx1", "idx2"));
        assertThat(items.getFirst().get(), aMapWithSize(1));
    }

    public void testTheChildrenOfIdenticalMappingsAreFoundOnce() {
        for (int n : new int[] { 1, 50 }) {
            AtomicLong lookups = new AtomicLong();
            List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                responses.add(
                    response("idx" + i, "same-mapping", counting(lookups, field("items", "nested"), field("items.sku", "keyword")))
                );
            }
            assertThat(IndexNestedFields.childResponses(responses).get("items"), hasSize(n));
            assertThat("indices: " + n, lookups.get(), lessThanOrEqualTo(10L));
        }
    }

    public void testWorkGrowsLinearlyWithTheNumberOfIndices() {
        for (int n : new int[] { 500, 2000 }) {
            AtomicLong lookups = new AtomicLong();
            List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                responses.add(
                    response("idx" + i, "mapping" + i, counting(lookups, field("p" + i, "nested"), field("p" + i + ".v", "keyword")))
                );
            }
            assertThat(IndexNestedFields.childResponses(responses), aMapWithSize(n));
            assertThat("indices: " + n, lookups.get(), lessThanOrEqualTo(10L * n));
        }
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static FieldCapabilitiesIndexResponse index(String name, IndexFieldCapabilities... fields) {
        return response(name, name, byName(fields));
    }

    private static FieldCapabilitiesIndexResponse response(String name, String mappingHash, Map<String, IndexFieldCapabilities> fields) {
        return new FieldCapabilitiesIndexResponse(name, mappingHash, fields, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    private static Map<String, IndexFieldCapabilities> byName(IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return byName;
    }

    private static Map<String, IndexFieldCapabilities> counting(AtomicLong lookups, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>() {
            @Override
            public IndexFieldCapabilities get(Object key) {
                lookups.incrementAndGet();
                return super.get(key);
            }
        };
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return byName;
    }
}
