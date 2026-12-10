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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class DatasetFieldTests extends ESTestCase {

    public void testValue() {
        DatasetField field = DatasetField.value("id", DataType.LONG, false);
        assertThat(field.name(), equalTo("id"));
        assertThat(field.type(), equalTo(DataType.LONG));
        assertFalse(field.nullable());
        assertTrue(field.children().isEmpty());
    }

    public void testEquality() {
        DatasetField a = DatasetField.value("id", DataType.LONG, true);
        assertThat(DatasetField.value("id", DataType.LONG, true), equalTo(a));
        assertThat(DatasetField.value("id", DataType.LONG, true).hashCode(), equalTo(a.hashCode()));
        assertThat(DatasetField.value("id", DataType.INTEGER, true), not(equalTo(a)));
        assertThat(DatasetField.value("id", DataType.LONG, false), not(equalTo(a)));
        assertThat(DatasetField.value("other", DataType.LONG, true), not(equalTo(a)));
    }

    /** Children compare as a map, as {@code EsField}'s properties do, so their order is not part of equality. */
    public void testChildOrderIsNotPartOfEquality() {
        Map<String, DatasetField> skuFirst = new LinkedHashMap<>();
        skuFirst.put("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        skuFirst.put("qty", DatasetField.value("qty", DataType.LONG, true));
        Map<String, DatasetField> qtyFirst = new LinkedHashMap<>();
        qtyFirst.put("qty", DatasetField.value("qty", DataType.LONG, true));
        qtyFirst.put("sku", DatasetField.value("sku", DataType.KEYWORD, true));

        DatasetField a = new DatasetField("items", DataType.OBJECT, true, skuFirst);
        DatasetField b = new DatasetField("items", DataType.OBJECT, true, qtyFirst);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());

        Map<String, DatasetField> retyped = new LinkedHashMap<>(skuFirst);
        retyped.put("qty", DatasetField.value("qty", DataType.INTEGER, true));
        assertNotEquals(a, new DatasetField("items", DataType.OBJECT, true, retyped));
    }

    public void testRejectsMissingComponents() {
        expectThrows(NullPointerException.class, () -> DatasetField.value(null, DataType.LONG, true));
        expectThrows(NullPointerException.class, () -> DatasetField.value("a", null, true));
        expectThrows(NullPointerException.class, () -> new DatasetField("a", DataType.LONG, true, null));
    }

    public void testRejectsNullChild() {
        Map<String, DatasetField> children = new LinkedHashMap<>();
        children.put("sku", null);
        expectThrows(NullPointerException.class, () -> new DatasetField("items", DataType.OBJECT, true, children));
    }

    /** {@code withName} renames the field and keeps its type, nullability and children. */
    public void testWithName() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = new DatasetField("items", DataType.OBJECT, false, children);

        DatasetField renamed = items.withName("line_items");
        assertThat(renamed, equalTo(new DatasetField("line_items", DataType.OBJECT, false, children)));
        assertThat(items.name(), equalTo("items"));
        assertThat(DatasetField.value("a", DataType.LONG, true).withName("b"), equalTo(DatasetField.value("b", DataType.LONG, true)));
    }

    /** {@code withNullable} sets nullability either way and keeps the name, type and children. */
    public void testWithNullable() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = new DatasetField("items", DataType.OBJECT, false, children);

        assertThat(items.withNullable(true), equalTo(new DatasetField("items", DataType.OBJECT, true, children)));
        assertThat(items.withNullable(true).withNullable(false), equalTo(items));
        assertFalse(items.nullable());
    }

    /** A field without children shares the one empty map rather than holding a copy of its own. */
    public void testNoChildrenSharesTheEmptyMap() {
        assertSame(Map.of(), DatasetField.value("id", DataType.LONG, false).children());
        assertSame(Map.of(), new DatasetField("id", DataType.LONG, false, new LinkedHashMap<>()).children());
    }

    /** Children keep the order the source gave them, are copied on construction and cannot be changed afterwards. */
    public void testChildrenKeepSourceOrderAndAreImmutable() {
        Map<String, DatasetField> given = new LinkedHashMap<>();
        for (String name : List.of("sku", "qty", "price", "dims")) {
            given.put(name, DatasetField.value(name, DataType.KEYWORD, true));
        }
        DatasetField items = new DatasetField("items", DataType.OBJECT, true, given);
        given.remove("sku");

        assertThat(items.children().keySet(), contains("sku", "qty", "price", "dims"));
        expectThrows(UnsupportedOperationException.class, () -> items.children().remove("qty"));
    }

    /** A source that describes nothing beyond its attributes reports one field per attribute, in order. */
    public void testColumnsDefaultFromSchema() {
        List<Attribute> schema = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "a", DataType.KEYWORD, Nullability.TRUE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "b.c", DataType.LONG, Nullability.FALSE, null, false)
        );
        SourceMetadata metadata = new SourceMetadata() {
            @Override
            public List<Attribute> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "test";
            }

            @Override
            public String location() {
                return "file:///x";
            }
        };

        assertThat(
            metadata.columns(),
            equalTo(List.of(DatasetField.value("a", DataType.KEYWORD, true), DatasetField.value("b.c", DataType.LONG, false)))
        );
    }
}
