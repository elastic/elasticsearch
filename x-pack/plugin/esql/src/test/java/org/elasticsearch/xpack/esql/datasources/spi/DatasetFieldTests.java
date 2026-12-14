/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DatasetFieldTests extends ESTestCase {

    public void testValue() {
        DatasetField field = DatasetField.value("id", DataType.LONG, false);
        assertThat(field.name(), equalTo("id"));
        assertThat(field.dataType(), equalTo(DataType.LONG));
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

    /** Children compare as a map, so their order is not part of equality. */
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

    /** A child must be keyed by its own name; a null key or another name is rejected. */
    public void testRejectsChildKeyedByAnotherName() {
        Map<String, DatasetField> renamed = Map.of("sku", DatasetField.value("qty", DataType.LONG, true));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("items", DataType.OBJECT, true, renamed)
        );
        assertThat(e.getMessage(), equalTo("field [items] has child [qty] keyed as [sku]"));
        Map<String, DatasetField> nullKey = new LinkedHashMap<>();
        nullKey.put(null, DatasetField.value("qty", DataType.LONG, true));
        IllegalArgumentException nullKeyError = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("items", DataType.OBJECT, true, nullKey)
        );
        assertThat(nullKeyError.getMessage(), equalTo("field [items] has child [qty] keyed as [null]"));
    }

    /**
     * A child keyed by a {@code String} equal to its name but not the same object is stored under its own name, so the
     * map holds no second copy of the text and the heap estimates, which count names only, match what is held.
     */
    public void testChildrenAreKeyedByTheirOwnName() {
        DatasetField sku = DatasetField.value("sku", DataType.KEYWORD, true);
        DatasetField qty = DatasetField.value("qty", DataType.LONG, true);
        Map<String, DatasetField> separateKeys = new LinkedHashMap<>();
        separateKeys.put(new StringBuilder("sku").toString(), sku);
        separateKeys.put(new StringBuilder("qty").toString(), qty);
        for (Map.Entry<String, DatasetField> given : separateKeys.entrySet()) {
            assertThat(given.getKey(), not(sameInstance(given.getValue().name())));
        }

        DatasetField items = new DatasetField("items", DataType.OBJECT, true, separateKeys);
        for (Map.Entry<String, DatasetField> child : items.children().entrySet()) {
            assertThat(child.getKey(), sameInstance(child.getValue().name()));
        }
        DatasetField canonical = new DatasetField("items", DataType.OBJECT, true, Map.of(sku.name(), sku, qty.name(), qty));
        assertThat(items, equalTo(canonical));
        assertThat(HeapEstimates.fieldBytes(items), equalTo(HeapEstimates.fieldBytes(canonical)));
        assertThat(HeapEstimates.columnBytes(items), equalTo(HeapEstimates.columnBytes(canonical)));
        // A map already keyed by the names is kept as it is.
        assertThat(items.withName("line_items").children(), sameInstance(items.children()));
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

    /** {@code withNullability} sets nullability either way and keeps the name, type and children. */
    public void testWithNullability() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = new DatasetField("items", DataType.OBJECT, false, children);

        assertThat(items.withNullability(true), equalTo(new DatasetField("items", DataType.OBJECT, true, children)));
        assertThat(items.withNullability(true).withNullability(false), equalTo(items));
        assertFalse(items.nullable());
    }

    /** A field without children has an empty map that cannot be changed and does not follow the caller's map. */
    public void testNoChildrenIsEmptyAndImmutable() {
        DatasetField value = DatasetField.value("id", DataType.LONG, false);
        assertTrue(value.children().isEmpty());
        expectThrows(UnsupportedOperationException.class, () -> value.children().put("x", value));
        Map<String, DatasetField> given = new LinkedHashMap<>();
        DatasetField empty = new DatasetField("id", DataType.LONG, false, given);
        given.put("x", value);
        assertTrue(empty.children().isEmpty());
        expectThrows(UnsupportedOperationException.class, () -> empty.children().put("x", value));
    }

    /** Children are copied on construction and cannot be changed afterwards. */
    public void testChildrenAreCopiedAndImmutable() {
        Map<String, DatasetField> given = new LinkedHashMap<>();
        for (String name : List.of("sku", "qty", "price", "dims")) {
            given.put(name, DatasetField.value(name, DataType.KEYWORD, true));
        }
        DatasetField items = new DatasetField("items", DataType.OBJECT, true, given);
        given.remove("sku");

        assertThat(items.children().keySet(), containsInAnyOrder("sku", "qty", "price", "dims"));
        expectThrows(UnsupportedOperationException.class, () -> items.children().remove("qty"));
    }

    /** {@link HeapEstimates#columnBytes(DatasetField)} charges a field's name and, recursively, each of its children. */
    public void testColumnBytesIncludesChildrenRecursively() {
        DatasetField leaf = DatasetField.value("id", DataType.LONG, true);
        assertThat(HeapEstimates.columnBytes(leaf), equalTo(HeapEstimates.columnBytes(2)));

        DatasetField city = DatasetField.value("city", DataType.KEYWORD, true);
        DatasetField addr = new DatasetField("addr", DataType.OBJECT, true, Map.of("city", city));
        DatasetField items = new DatasetField("items", DataType.UNSUPPORTED, true, Map.of("addr", addr, "id", leaf));
        assertThat(
            HeapEstimates.columnBytes(items),
            equalTo(
                HeapEstimates.columnBytes(5) + HeapEstimates.columnBytes(4) + HeapEstimates.columnBytes(4) + HeapEstimates.columnBytes(2)
            )
        );
    }

    /**
     * {@link HeapEstimates#fieldBytes} is the record and its name, nothing for the shared empty children map, and for
     * children their map's entries and, recursively, each child.
     */
    public void testFieldBytesIncludesChildrenRecursively() {
        long shell = RamUsageEstimator.shallowSizeOfInstance(DatasetField.class);
        DatasetField leaf = DatasetField.value("id", DataType.LONG, true);
        assertThat(HeapEstimates.fieldBytes(leaf), equalTo(shell + HeapEstimates.stringBytes("id")));

        DatasetField city = DatasetField.value("city", DataType.KEYWORD, true);
        DatasetField addr = new DatasetField("addr", DataType.OBJECT, true, Map.of("city", city));
        DatasetField items = new DatasetField("items", DataType.UNSUPPORTED, true, Map.of("addr", addr, "id", leaf));
        long addrBytes = shell + HeapEstimates.stringBytes("addr") + HeapEstimates.mapShapeBytes(addr.children()) + HeapEstimates
            .fieldBytes(city);
        assertThat(
            HeapEstimates.fieldBytes(items),
            equalTo(
                shell + HeapEstimates.stringBytes("items") + HeapEstimates.mapShapeBytes(items.children()) + addrBytes + HeapEstimates
                    .fieldBytes(leaf)
            )
        );
    }
}
