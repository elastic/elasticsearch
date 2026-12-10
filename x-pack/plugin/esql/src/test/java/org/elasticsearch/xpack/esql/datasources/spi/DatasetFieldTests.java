/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SchemaConflict;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class DatasetFieldTests extends ESTestCase {

    public void testValue() {
        DatasetField field = DatasetField.value("id", DataType.LONG, Nullability.FALSE);
        assertThat(field.name(), equalTo("id"));
        assertThat(field.type(), equalTo(DataType.LONG));
        assertThat(field.nullability(), equalTo(Nullability.FALSE));
        assertFalse(field.collection());
        assertTrue(field.children().isEmpty());
        assertNull(field.conflict());
    }

    /** Children are part of a field's identity in their order, so a reordered tree is a different schema. */
    public void testChildOrderIsPartOfEquality() {
        Map<String, DatasetField> skuFirst = new LinkedHashMap<>();
        skuFirst.put("sku", DatasetField.value("sku", DataType.KEYWORD, Nullability.TRUE));
        skuFirst.put("qty", DatasetField.value("qty", DataType.LONG, Nullability.TRUE));
        Map<String, DatasetField> qtyFirst = new LinkedHashMap<>();
        qtyFirst.put("qty", DatasetField.value("qty", DataType.LONG, Nullability.TRUE));
        qtyFirst.put("sku", DatasetField.value("sku", DataType.KEYWORD, Nullability.TRUE));

        DatasetField a = new DatasetField("items", DataType.UNSUPPORTED, Nullability.TRUE, true, skuFirst, null);
        DatasetField b = new DatasetField("items", DataType.UNSUPPORTED, Nullability.TRUE, true, qtyFirst, null);
        DatasetField c = new DatasetField("items", DataType.UNSUPPORTED, Nullability.TRUE, true, new LinkedHashMap<>(skuFirst), null);

        assertNotEquals(a, b);
        assertEquals(a, c);
        assertEquals(a.hashCode(), c.hashCode());
    }

    public void testRejectsMissingComponents() {
        expectThrows(NullPointerException.class, () -> DatasetField.value("a", DataType.LONG, null));
        expectThrows(NullPointerException.class, () -> new DatasetField("a", DataType.LONG, Nullability.TRUE, false, null, null));
    }

    /** A field without children shares the one empty map rather than holding a copy of its own. */
    public void testNoChildrenSharesTheEmptyMap() {
        assertSame(Map.of(), DatasetField.value("id", DataType.LONG, Nullability.FALSE).children());
        assertSame(Map.of(), new DatasetField("id", DataType.LONG, Nullability.FALSE, false, new LinkedHashMap<>(), null).children());
    }

    /** Children keep the order the source gave them, whatever map they were handed in, and cannot be changed afterwards. */
    public void testChildrenKeepSourceOrderAndAreImmutable() {
        Map<String, DatasetField> given = new LinkedHashMap<>();
        for (String name : List.of("sku", "qty", "price", "dims")) {
            given.put(name, DatasetField.value(name, DataType.KEYWORD, Nullability.TRUE));
        }
        DatasetField items = new DatasetField("items", DataType.UNSUPPORTED, Nullability.TRUE, true, given, null);
        given.remove("sku");

        assertThat(items.children().keySet(), contains("sku", "qty", "price", "dims"));
        expectThrows(UnsupportedOperationException.class, () -> items.children().remove("qty"));
    }

    public void testChildKeyedByAnotherName() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField(
                "items",
                DataType.UNSUPPORTED,
                Nullability.TRUE,
                true,
                Map.of("qty", DatasetField.value("sku", DataType.KEYWORD, Nullability.TRUE)),
                null
            )
        );
        assertThat(e.getMessage(), containsString("child [sku] of [items] is keyed as [qty]"));
    }

    /** Two fields are equal only when their whole trees are, so merging and interning see a changed element. */
    public void testEqualityCoversChildrenAndConflict() {
        DatasetField a = collection("items", DataType.LONG, null);
        assertThat(collection("items", DataType.LONG, null), equalTo(a));
        assertThat(collection("items", DataType.LONG, null).hashCode(), equalTo(a.hashCode()));
        assertThat(collection("items", DataType.INTEGER, null), not(equalTo(a)));
        assertThat(collection("items", DataType.LONG, new SchemaConflict("differs")), not(equalTo(a)));
    }

    /** A source that describes nothing beyond its attributes reports one value field per attribute, in order. */
    public void testColumnsDefaultFromSchema() {
        List<Attribute> schema = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "a", DataType.KEYWORD, Nullability.TRUE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "b.c", DataType.LONG, Nullability.FALSE, null, false)
        );
        SourceMetadata metadata = new SimpleSourceMetadata(schema, "test", "file:///x");

        assertThat(
            metadata.columns(),
            equalTo(
                List.of(
                    DatasetField.value("a", DataType.KEYWORD, Nullability.TRUE),
                    DatasetField.value("b.c", DataType.LONG, Nullability.FALSE)
                )
            )
        );
    }

    private static DatasetField collection(String name, DataType qtyType, SchemaConflict conflict) {
        return new DatasetField(
            name,
            DataType.UNSUPPORTED,
            Nullability.TRUE,
            true,
            Map.of("qty", DatasetField.value("qty", qtyType, Nullability.TRUE)),
            conflict
        );
    }
}
