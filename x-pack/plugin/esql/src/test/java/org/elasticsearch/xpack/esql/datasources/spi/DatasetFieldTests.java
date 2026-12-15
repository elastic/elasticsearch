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

        DatasetField a = DatasetField.struct("items", true, skuFirst);
        DatasetField b = DatasetField.struct("items", true, qtyFirst);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());

        Map<String, DatasetField> retyped = new LinkedHashMap<>(skuFirst);
        retyped.put("qty", DatasetField.value("qty", DataType.INTEGER, true));
        assertNotEquals(a, DatasetField.struct("items", true, retyped));
    }

    /** A child must be keyed by its own name; a null key or another name is rejected. */
    public void testRejectsChildKeyedByAnotherName() {
        Map<String, DatasetField> renamed = Map.of("sku", DatasetField.value("qty", DataType.LONG, true));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> DatasetField.struct("items", true, renamed));
        assertThat(e.getMessage(), equalTo("field [items] has child [qty] keyed as [sku]"));
        Map<String, DatasetField> nullKey = new LinkedHashMap<>();
        nullKey.put(null, DatasetField.value("qty", DataType.LONG, true));
        IllegalArgumentException nullKeyError = expectThrows(
            IllegalArgumentException.class,
            () -> DatasetField.struct("items", true, nullKey)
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

        DatasetField items = DatasetField.struct("items", true, separateKeys);
        for (Map.Entry<String, DatasetField> child : items.children().entrySet()) {
            assertThat(child.getKey(), sameInstance(child.getValue().name()));
        }
        DatasetField canonical = DatasetField.struct("items", true, Map.of(sku.name(), sku, qty.name(), qty));
        assertThat(items, equalTo(canonical));
        // A map already keyed by the names is kept as it is.
        assertThat(items.withName("line_items").children(), sameInstance(items.children()));
    }

    /** {@code withName} renames the field and keeps its type, nullability and children. */
    public void testWithName() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = DatasetField.struct("items", false, children);

        DatasetField renamed = items.withName("line_items");
        assertThat(renamed, equalTo(DatasetField.struct("line_items", false, children)));
        assertThat(items.name(), equalTo("items"));
        assertThat(DatasetField.value("a", DataType.LONG, true).withName("b"), equalTo(DatasetField.value("b", DataType.LONG, true)));
    }

    /** {@code withNullability} sets nullability either way and keeps the name, type and children. */
    public void testWithNullability() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = DatasetField.struct("items", false, children);

        assertThat(items.withNullability(true), equalTo(DatasetField.struct("items", true, children)));
        assertThat(items.withNullability(true).withNullability(false), equalTo(items));
        assertFalse(items.nullable());
    }

    /** A field without children has an empty map that cannot be changed and does not follow the caller's map. */
    public void testNoChildrenIsEmptyAndImmutable() {
        DatasetField value = DatasetField.value("id", DataType.LONG, false);
        assertTrue(value.children().isEmpty());
        expectThrows(UnsupportedOperationException.class, () -> value.children().put("x", value));
        Map<String, DatasetField> given = new LinkedHashMap<>();
        DatasetField empty = new DatasetField("id", DatasetField.Kind.VALUE, DataType.LONG, false, given);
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
        DatasetField items = DatasetField.struct("items", true, given);
        given.remove("sku");

        assertThat(items.children().keySet(), containsInAnyOrder("sku", "qty", "price", "dims"));
        expectThrows(UnsupportedOperationException.class, () -> items.children().remove("qty"));
    }

    /** {@link HeapEstimates#columnBytes(DatasetField)} charges a field's name and, recursively, each of its children. */
    public void testColumnBytesIncludesChildrenRecursively() {
        DatasetField leaf = DatasetField.value("id", DataType.LONG, true);
        assertThat(HeapEstimates.columnBytes(leaf), equalTo(HeapEstimates.columnBytes(2)));

        DatasetField city = DatasetField.value("city", DataType.KEYWORD, true);
        DatasetField addr = DatasetField.struct("addr", true, Map.of("city", city));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("addr", addr, "id", leaf)));
        assertThat(
            HeapEstimates.columnBytes(items),
            equalTo(
                HeapEstimates.columnBytes(5) + HeapEstimates.columnBytes(items.element().name().length()) + HeapEstimates.columnBytes(4)
                    + HeapEstimates.columnBytes(4) + HeapEstimates.columnBytes(2)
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
        DatasetField addr = DatasetField.struct("addr", true, Map.of("city", city));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("addr", addr, "id", leaf)));
        long addrBytes = shell + HeapEstimates.stringBytes("addr") + HeapEstimates.mapShapeBytes(addr.children()) + HeapEstimates
            .fieldBytes(city);
        DatasetField element = items.element();
        long elementBytes = shell + HeapEstimates.stringBytes(element.name()) + HeapEstimates.mapShapeBytes(element.children()) + addrBytes
            + HeapEstimates.fieldBytes(leaf);
        assertThat(
            HeapEstimates.fieldBytes(items),
            equalTo(shell + HeapEstimates.stringBytes("items") + HeapEstimates.mapShapeBytes(items.children()) + elementBytes)
        );
    }

    private static final DatasetField LONG_VALUE = DatasetField.value("n", DataType.LONG, true);

    /** A value holds no fields, and is not an object, which is what a struct is. */
    public void testValueHasNoChildrenAndIsNotAnObject() {
        Map<String, DatasetField> child = Map.of("n", LONG_VALUE);
        IllegalArgumentException withChildren = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("v", DatasetField.Kind.VALUE, DataType.KEYWORD, true, child)
        );
        assertEquals("value [v] has children", withChildren.getMessage());
        IllegalArgumentException object = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("v", DatasetField.Kind.VALUE, DataType.OBJECT, true, Map.of())
        );
        assertEquals("value [v] is [OBJECT], which is a struct's type", object.getMessage());
    }

    public void testStructIsAnObject() {
        assertEquals(DataType.OBJECT, DatasetField.struct("s", true, Map.of("n", LONG_VALUE)).dataType());
        // A struct may hold no fields.
        assertTrue(DatasetField.struct("s", true, Map.of()).children().isEmpty());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("s", DatasetField.Kind.STRUCT, DataType.UNSUPPORTED, true, Map.of("n", LONG_VALUE))
        );
        assertEquals("struct [s] must be [OBJECT], got [UNSUPPORTED]", e.getMessage());
    }

    public void testListHasItsElementAsItsOneChild() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.Kind.LIST, list.kind());
        assertEquals(DataType.UNSUPPORTED, list.dataType());
        assertEquals(1, list.children().size());
        assertEquals(LONG_VALUE.withName(list.element().name()), list.element());

        DatasetField element = list.element();
        for (Map<String, DatasetField> children : List.<Map<String, DatasetField>>of(
            Map.of(),
            Map.of("n", LONG_VALUE),
            Map.of(element.name(), element, "n", LONG_VALUE)
        )) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new DatasetField("l", DatasetField.Kind.LIST, DataType.UNSUPPORTED, true, children)
            );
            assertThat(e.getMessage(), equalTo("list [l] must have its element as its one child, got " + children.keySet()));
        }
        IllegalArgumentException typed = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("l", DatasetField.Kind.LIST, DataType.KEYWORD, true, list.children())
        );
        assertEquals("list [l] must be [UNSUPPORTED], got [KEYWORD]", typed.getMessage());
    }

    public void testMapHasItsKeyAndItsValueAsItsChildren() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, true);
        DatasetField map = DatasetField.map("m", true, key, LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.kind());
        assertEquals(DataType.UNSUPPORTED, map.dataType());
        assertEquals(2, map.children().size());
        assertEquals(DataType.KEYWORD, map.key().dataType());
        assertEquals(DataType.LONG, map.value().dataType());

        Map<String, DatasetField> keyOnly = Map.of(map.key().name(), map.key());
        Map<String, DatasetField> withAnother = Map.of(map.key().name(), map.key(), map.value().name(), map.value(), "n", LONG_VALUE);
        Map<String, DatasetField> otherNames = Map.of(map.key().name(), map.key(), "n", LONG_VALUE);
        for (Map<String, DatasetField> children : List.of(keyOnly, withAnother, otherNames)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new DatasetField("m", DatasetField.Kind.MAP, DataType.UNSUPPORTED, true, children)
            );
            assertThat(e.getMessage(), equalTo("map [m] must have its key and its value as its children, got " + children.keySet()));
        }
        // A map a source can serve is flattened; until then it is unsupported, and nothing else.
        assertEquals(DataType.FLATTENED, new DatasetField("m", DatasetField.Kind.MAP, DataType.FLATTENED, true, map.children()).dataType());
        IllegalArgumentException typed = expectThrows(
            IllegalArgumentException.class,
            () -> new DatasetField("m", DatasetField.Kind.MAP, DataType.KEYWORD, true, map.children())
        );
        assertEquals("map [m] must be [UNSUPPORTED] or [FLATTENED], got [KEYWORD]", typed.getMessage());
    }

    /** A struct may hold a field named as a list's element is. The kind tells the struct from the list. */
    public void testStructFieldNamedAsAListsElementIsNotAList() {
        DatasetField list = DatasetField.list("x", true, LONG_VALUE);
        String elementName = list.element().name();
        DatasetField struct = DatasetField.struct("x", true, Map.of(elementName, list.element()));
        assertEquals(DatasetField.Kind.STRUCT, struct.kind());
        assertEquals(list.children(), struct.children());
        assertNotEquals(list, struct);
        expectThrows(IllegalStateException.class, struct::element);
    }

    public void testElementKeyAndValueAreOnlyThoseOfAListAndAMap() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), LONG_VALUE);
        assertEquals(
            "field [n] is a VALUE, which has no element",
            expectThrows(IllegalStateException.class, LONG_VALUE::element).getMessage()
        );
        assertEquals("field [m] is a MAP, which has no element", expectThrows(IllegalStateException.class, map::element).getMessage());
        assertEquals("field [l] is a LIST, which has no key", expectThrows(IllegalStateException.class, list::key).getMessage());
        assertEquals("field [l] is a LIST, which has no value", expectThrows(IllegalStateException.class, list::value).getMessage());
    }

    public void testRenamingAndNullabilityKeepTheKind() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.list("renamed", true, LONG_VALUE), list.withName("renamed"));
        assertEquals(DatasetField.list("l", false, LONG_VALUE), list.withNullability(false));
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.withName("renamed").withNullability(false).kind());
    }
}
