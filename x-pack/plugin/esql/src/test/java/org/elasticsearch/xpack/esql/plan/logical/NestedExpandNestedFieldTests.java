/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Which nested fields an expansion consumes is decided from {@link NestedField} alone, so a source whose nested fields are not
 * index fields gets the same answer as an index.
 */
public class NestedExpandNestedFieldTests extends ESTestCase {
    /** A nested field that is not an {@link EsField}, as a source other than an index describes one. */
    private record OtherNestedField(Kind kind, String path, String conflict) implements NestedField {}

    public void testBoundExpansionConsumesItsCollectionAndCollectionsUnderIt() {
        NestedExpand expand = bound("items");
        assertTrue(expand.expands(new OtherNestedField(NestedField.Kind.COLLECTION, "items", null)));
        assertTrue(expand.expands(new OtherNestedField(NestedField.Kind.VALUE, "items", null)));
        assertTrue(expand.expands(new OtherNestedField(NestedField.Kind.VALUE, "items.parts", null)));
        assertFalse(expand.expands(new OtherNestedField(NestedField.Kind.VALUE, "itemsx", null)));
        assertFalse(expand.expands(new OtherNestedField(NestedField.Kind.COLLECTION, "events", null)));
    }

    public void testUnboundExpansionConsumesEveryNestedField() {
        LogicalPlan child = new LocalRelation(Source.EMPTY, List.of(), EmptyLocalSupplier.EMPTY);
        NestedExpand expand = new NestedExpand(Source.EMPTY, child, new ReferenceAttribute(Source.EMPTY, "items", DataType.KEYWORD));
        assertTrue(expand.expands(new OtherNestedField(NestedField.Kind.COLLECTION, "events", null)));
    }

    /** An index's nested field gets the answer the other source's does. */
    public void testIndexNestedFieldIsConsumedTheSameWay() {
        NestedExpand expand = bound("items");
        assertTrue(expand.expands(indexField("items.sku", "items")));
        assertFalse(expand.expands(indexField("events.code", "events")));
    }

    public void testOfReadsTheIndexNestedFieldOfAnAttribute() {
        NestedScopeField field = indexField("items.sku", "items");
        Attribute scope = new FieldAttribute(Source.EMPTY, NestedField.NAMESPACE, null, NestedField.PREFIX + "items.sku", field, true);
        assertThat(NestedField.of(scope), sameInstance(field));
        EsField plain = new EsField("id", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        assertThat(NestedField.of(new FieldAttribute(Source.EMPTY, null, null, "id", plain)), nullValue());
        assertThat(NestedField.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD)), nullValue());
    }

    private static NestedExpand bound(String path) {
        LogicalPlan child = new LocalRelation(Source.EMPTY, List.of(), EmptyLocalSupplier.EMPTY);
        return new NestedExpand(Source.EMPTY, child, null, path, List.of(), List.of(), null);
    }

    private static NestedScopeField indexField(String name, String path) {
        EsField leaf = new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        return new NestedScopeField(name, DataType.KEYWORD, Map.of(), path, NestedField.Kind.VALUE, null, leaf);
    }
}
