/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

public class IndexNestedFieldsTests extends ESTestCase {

    /**
     * A field is owned by the nearest nested object that holds it, and a nested object by the one that holds it in turn. A runtime
     * field is defined at the root of the mapping whatever its name, so the top-level documents own it.
     */
    public void testTheNearestNestedObjectOwnsAField() {
        Map<String, IndexFieldCapabilities> fields = byName(
            field("id", "keyword"),
            field("items", "nested"),
            field("items.price", "long"),
            new IndexFieldCapabilitiesBuilder("items.tax", "long").isRuntimeField(true).build(),
            field("items.dims", "object"),
            field("items.dims.w", "long"),
            field("items.parts", "nested"),
            field("items.parts.cost", "double")
        );
        assertThat(IndexNestedFields.nestedOwner(fields.get("id"), fields), nullValue());
        assertThat(IndexNestedFields.nestedOwner(fields.get("items"), fields), nullValue());
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.price"), fields), equalTo("items"));
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.tax"), fields), nullValue());
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.dims"), fields), equalTo("items"));
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.dims.w"), fields), equalTo("items"));
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.parts"), fields), equalTo("items"));
        assertThat(IndexNestedFields.nestedOwner(fields.get("items.parts.cost"), fields), equalTo("items.parts"));
    }

    /** Under an object, the nested object is still what owns the fields below it. */
    public void testAnObjectOwnsNothing() {
        Map<String, IndexFieldCapabilities> fields = byName(
            field("o", "object"),
            field("o.v", "long"),
            field("o.items", "nested"),
            field("o.items.sku", "keyword")
        );
        assertThat(IndexNestedFields.nestedOwner(fields.get("o.v"), fields), nullValue());
        assertThat(IndexNestedFields.nestedOwner(fields.get("o.items"), fields), nullValue());
        assertThat(IndexNestedFields.nestedOwner(fields.get("o.items.sku"), fields), equalTo("o.items"));
    }

    /** The work is linear in the number of fields of the distinct mappings. */
    public void testWorkGrowsLinearlyWithTheNumberOfMappings() {
        for (int n : new int[] { 500, 2000 }) {
            AtomicLong lookups = new AtomicLong();
            List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                responses.add(
                    response("idx" + i, "mapping" + i, counting(lookups, field("p" + i, "nested"), field("p" + i + ".v", "keyword")))
                );
            }
            assertThat(resolve(responses), aMapWithSize(n));
            assertThat("mappings: " + n, lookups.get(), lessThanOrEqualTo(10L * n));
        }
    }

    /** Whether other nested objects hold a child too is known from collecting the children, not looked for in every collection. */
    public void testBuildingTheChildrenDoesNotSearchTheOtherCollections() {
        assumeTrue("the nested type needs the nested feature flag", DataType.NESTED.supportedVersion().supportedLocally());
        int n = 100;
        List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
        Map<String, EsField> columns = new HashMap<>();
        for (int i = 0; i < n; i++) {
            responses.add(response("idx" + i, "mapping" + i, byName(field("p" + i, "nested"), field("p" + i + ".v", "keyword"))));
            columns.put("p" + i, new EsField("p" + i, DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
        }
        IndexNestedFields.Children children = IndexNestedFields.Children.collect(responses, Set.of());
        AtomicLong searches = new AtomicLong();
        children.byCollection().replaceAll((collection, names) -> new HashMap<>(names) {
            @Override
            public boolean containsKey(Object key) {
                searches.incrementAndGet();
                return super.containsKey(key);
            }
        });
        IndexNestedFields.giveCollectionsTheirChildren(
            columns,
            null,
            children,
            (name, fullName, collection, occurrences) -> new EsField(
                name,
                DataType.KEYWORD,
                Map.of(),
                true,
                EsField.TimeSeriesFieldType.NONE
            )
        );
        assertThat(((NestedEsField) columns.get("p0")).children(), aMapWithSize(1));
        assertThat(searches.get(), lessThanOrEqualTo((long) n));
    }

    /**
     * A runtime field is a field of the top-level documents in every index, so the collection it is named under is any nested object
     * that another index maps at its path, whether its own index maps that path as an object or not at all.
     */
    public void testRuntimeFieldIsNamedUnderTheNestedObjectThatAnotherIndexMaps() {
        assumeTrue("the nested type needs the nested feature flag", DataType.NESTED.supportedVersion().supportedLocally());
        IndexFieldCapabilities calc = new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build();
        IndexFieldCapabilities cost = new IndexFieldCapabilitiesBuilder("items.parts.cost", "long").isRuntimeField(true).build();
        IndexFieldCapabilities other = new IndexFieldCapabilitiesBuilder("o.x", "long").isRuntimeField(true).build();
        FieldCapabilitiesIndexResponse nested = response(
            "nested",
            "nested",
            byName(field("items", "nested"), field("items.calc", "long"), field("items.parts", "nested"), field("o", "object"))
        );
        for (Map<String, IndexFieldCapabilities> runtime : List.of(
            byName(field("items", "object"), field("items.parts", "object"), field("o", "object"), calc, cost, other),
            byName(calc, cost, other)
        )) {
            for (List<FieldCapabilitiesIndexResponse> responses : List.of(
                List.of(response("runtime", "runtime", runtime), nested),
                List.of(nested, response("runtime", "runtime", runtime))
            )) {
                IndexNestedFields.Children children = IndexNestedFields.Children.collect(responses, Set.of());
                assertThat(
                    children.runtimeFields(),
                    equalTo(Map.of("items", Set.of("items.calc"), "items.parts", Set.of("items.parts.cost")))
                );
            }
        }
    }

    private static Map<String, EsField> resolve(List<FieldCapabilitiesIndexResponse> responses) {
        assumeTrue("the nested type needs the nested feature flag", DataType.NESTED.supportedVersion().supportedLocally());
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(responses).build();
        return IndexResolver.mergedMappings(
            "*",
            false,
            new IndexResolver.FieldsInfo(caps, TransportVersion.current(), false, false, false, false, false, false, true, null, true),
            false,
            IndexResolver.DO_NOT_GROUP
        ).get().mapping();
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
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
