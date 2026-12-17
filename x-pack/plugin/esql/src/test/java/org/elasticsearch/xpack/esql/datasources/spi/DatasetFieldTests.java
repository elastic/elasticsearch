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

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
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

    /** A field without children has an empty map that cannot be changed, and a struct's does not follow the caller's map. */
    public void testNoChildrenIsEmptyAndImmutable() {
        DatasetField value = DatasetField.value("id", DataType.LONG, false);
        assertTrue(value.children().isEmpty());
        expectThrows(UnsupportedOperationException.class, () -> value.children().put("x", value));
        Map<String, DatasetField> given = new LinkedHashMap<>();
        DatasetField empty = DatasetField.struct("id", false, given);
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
                HeapEstimates.columnBytes(5) + HeapEstimates.columnBytes(elementOf(items).name().length()) + HeapEstimates.columnBytes(4)
                    + HeapEstimates.columnBytes(4) + HeapEstimates.columnBytes(2)
            )
        );
    }

    private static final long VALUE_SHELL = RamUsageEstimator.shallowSizeOfInstance(DatasetField.ValueField.class);
    private static final long STRUCT_SHELL = RamUsageEstimator.shallowSizeOfInstance(DatasetField.StructField.class);
    private static final long LIST_SHELL = RamUsageEstimator.shallowSizeOfInstance(DatasetField.ListField.class);
    private static final long MAP_SHELL = RamUsageEstimator.shallowSizeOfInstance(DatasetField.MapField.class);

    /**
     * {@link HeapEstimates#fieldBytes} is the record of the field's own class and its name and, recursively, each child. A
     * struct is charged the entries of the map it holds; a list holds its element without one.
     */
    public void testFieldBytesIncludesChildrenRecursively() {
        DatasetField leaf = DatasetField.value("id", DataType.LONG, true);
        assertThat(HeapEstimates.fieldBytes(leaf), equalTo(VALUE_SHELL + HeapEstimates.stringBytes("id")));

        DatasetField city = DatasetField.value("city", DataType.KEYWORD, true);
        DatasetField addr = DatasetField.struct("addr", true, Map.of("city", city));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("addr", addr, "id", leaf)));
        long addrBytes = STRUCT_SHELL + HeapEstimates.stringBytes("addr") + HeapEstimates.mapShapeBytes(addr.children()) + HeapEstimates
            .fieldBytes(city);
        DatasetField element = elementOf(items);
        long elementBytes = STRUCT_SHELL + HeapEstimates.stringBytes(element.name()) + HeapEstimates.mapShapeBytes(element.children())
            + addrBytes + HeapEstimates.fieldBytes(leaf);
        assertThat(HeapEstimates.fieldBytes(items), equalTo(LIST_SHELL + HeapEstimates.stringBytes("items") + elementBytes));
    }

    /** Each kind is charged the record of its own class: a value and a list hold no map, and a map holds its two children directly. */
    public void testFieldBytesPerKind() {
        long name = HeapEstimates.stringBytes("f");
        long key = VALUE_SHELL + HeapEstimates.stringBytes(DatasetField.KEY_NAME);
        long value = VALUE_SHELL + HeapEstimates.stringBytes(DatasetField.VALUE_NAME);
        long element = VALUE_SHELL + HeapEstimates.stringBytes(DatasetField.ELEMENT_NAME);
        long n = VALUE_SHELL + HeapEstimates.stringBytes("n");

        assertEquals(VALUE_SHELL + name, HeapEstimates.fieldBytes(LONG_VALUE.withName("f")));
        assertEquals(STRUCT_SHELL + name, HeapEstimates.fieldBytes(DatasetField.struct("f", true, Map.of())));
        Map<String, DatasetField> fields = Map.of("n", LONG_VALUE);
        assertEquals(
            STRUCT_SHELL + name + HeapEstimates.mapShapeBytes(fields) + n,
            HeapEstimates.fieldBytes(DatasetField.struct("f", true, fields))
        );
        assertEquals(LIST_SHELL + name + element, HeapEstimates.fieldBytes(DatasetField.list("f", true, LONG_VALUE)));
        assertEquals(MAP_SHELL + name + key + value, HeapEstimates.fieldBytes(DatasetField.map("f", true, LONG_VALUE, LONG_VALUE)));
    }

    private static final DatasetField LONG_VALUE = DatasetField.value("n", DataType.LONG, true);

    public void testStructIsAnObject() {
        DatasetField struct = DatasetField.struct("s", true, Map.of("n", LONG_VALUE));
        assertEquals(DatasetField.Kind.STRUCT, struct.kind());
        assertEquals(DataType.OBJECT, struct.dataType());
        assertTrue(DatasetField.struct("s", true, Map.of()).children().isEmpty());
    }

    public void testListHasItsElementAsItsOneChild() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.Kind.LIST, list.kind());
        assertEquals(DataType.UNSUPPORTED, list.dataType());
        assertEquals(1, list.children().size());
        assertEquals(LONG_VALUE.withName(DatasetField.ELEMENT_NAME), elementOf(list));
        assertEquals(Map.of(DatasetField.ELEMENT_NAME, elementOf(list)), list.children());
    }

    public void testMapHasItsKeyAndItsValueAsItsChildren() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, true);
        DatasetField map = DatasetField.map("m", true, key, LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.kind());
        assertEquals(DataType.UNSUPPORTED, map.dataType());
        assertEquals(2, map.children().size());
        DatasetField.MapField typed = (DatasetField.MapField) map;
        assertEquals(key.withName(DatasetField.KEY_NAME), typed.key());
        assertEquals(LONG_VALUE.withName(DatasetField.VALUE_NAME), typed.value());
        assertEquals(Map.of(DatasetField.KEY_NAME, typed.key(), DatasetField.VALUE_NAME, typed.value()), map.children());
    }

    /** A struct may hold a field named as a list's element is. The kind tells the struct from the list. */
    public void testStructFieldNamedAsAListsElementIsNotAList() {
        DatasetField list = DatasetField.list("x", true, LONG_VALUE);
        String elementName = elementOf(list).name();
        DatasetField struct = DatasetField.struct("x", true, Map.of(elementName, elementOf(list)));
        assertEquals(DatasetField.Kind.STRUCT, struct.kind());
        assertEquals(list.children(), struct.children());
        assertNotEquals(list, struct);
    }

    /**
     * Only a {@link DatasetField.ListField} has an {@code element()} and only a {@link DatasetField.MapField} a {@code key()}
     * and a {@code value()}, so asking another kind for one does not compile, and neither does a value with children, a list
     * with no element or two, or a struct that is not an object. What is left to check is that each factory gives its class.
     */
    public void testEachFactoryGivesItsClassAndItsKind() {
        // A struct's field may have the name a list's element has: that does not make the struct a list.
        DatasetField named = LONG_VALUE.withName(DatasetField.ELEMENT_NAME);
        Map<DatasetField, DatasetField.Kind> kinds = Map.of(
            LONG_VALUE,
            DatasetField.Kind.VALUE,
            DatasetField.struct("s", true, Map.of(named.name(), named)),
            DatasetField.Kind.STRUCT,
            DatasetField.list("l", true, LONG_VALUE),
            DatasetField.Kind.LIST,
            DatasetField.map("m", true, LONG_VALUE, LONG_VALUE),
            DatasetField.Kind.MAP
        );
        kinds.forEach((field, kind) -> {
            assertEquals(kind, field.kind());
            assertThat(field, instanceOf(switch (kind) {
                case VALUE -> DatasetField.ValueField.class;
                case STRUCT -> DatasetField.StructField.class;
                case LIST -> DatasetField.ListField.class;
                case MAP -> DatasetField.MapField.class;
            }));
            assertEquals(kind, field.withName("renamed").withNullability(field.nullable() == false).kind());
        });
    }

    /** What a field holds is there from construction: no accessor of any kind answers null, however deep the field is. */
    public void testNoAccessorIsNull() {
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField struct = DatasetField.struct("s", true, Map.of("m", map, "n", LONG_VALUE));
        assertNoNulls(DatasetField.list("l", false, DatasetField.list("inner", true, struct)));
    }

    private static void assertNoNulls(DatasetField field) {
        assertNotNull(field.name());
        assertNotNull(field.name(), field.dataType());
        assertNotNull(field.name(), field.kind());
        assertNotNull(field.name(), field.typeName());
        assertNotNull(field.name(), field.childFields());
        assertNotNull(field.name(), field.children());
        switch (field) {
            case DatasetField.ValueField value -> assertTrue(value.children().isEmpty());
            case DatasetField.StructField struct -> assertEquals(struct.fields(), struct.children());
            case DatasetField.ListField list -> assertEquals(DatasetField.ELEMENT_NAME, list.element().name());
            case DatasetField.MapField map -> {
                assertEquals(DatasetField.KEY_NAME, map.key().name());
                assertEquals(DatasetField.VALUE_NAME, map.value().name());
            }
        }
        field.children().values().forEach(DatasetFieldTests::assertNoNulls);
    }

    /** A list or a map must be given its children: there is none to hold in their place. */
    public void testAListNeedsItsElementAndAMapItsKeyAndItsValue() {
        expectThrows(NullPointerException.class, () -> DatasetField.list("l", true, null));
        expectThrows(NullPointerException.class, () -> DatasetField.map("m", true, null, LONG_VALUE));
        expectThrows(NullPointerException.class, () -> DatasetField.map("m", true, LONG_VALUE, null));
        expectThrows(NullPointerException.class, () -> DatasetField.struct("s", true, null));
    }

    /**
     * Fields of different kinds are never equal, whatever else they share, and two trees built apart are equal with one hash:
     * a set of distinct fields keeps one of each, which is how equal columns of many files come to share an instance.
     */
    public void testEqualityAcrossKinds() {
        List<DatasetField> sameName = List.of(
            DatasetField.value("x", DataType.UNSUPPORTED, true),
            DatasetField.value("x", DataType.OBJECT, true),
            DatasetField.struct("x", true, Map.of()),
            DatasetField.struct("x", true, Map.of(DatasetField.ELEMENT_NAME, LONG_VALUE.withName(DatasetField.ELEMENT_NAME))),
            DatasetField.list("x", true, LONG_VALUE),
            DatasetField.map("x", true, LONG_VALUE, LONG_VALUE)
        );
        Map<DatasetField, DatasetField> distinct = new HashMap<>();
        for (DatasetField field : sameName) {
            assertNull(field.typeName(), distinct.putIfAbsent(field, field));
        }
        for (int i = 0; i < sameName.size(); i++) {
            for (int j = 0; j < sameName.size(); j++) {
                assertEquals(i + " and " + j, i == j, sameName.get(i).equals(sameName.get(j)));
            }
        }

        DatasetField a = tree();
        DatasetField b = tree();
        assertNotSame(a, b);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertSame(a, distinct.computeIfAbsent(a, field -> field));
        assertSame(a, distinct.get(b));
        // The element's name is not part of a list, nor a key's or a value's of a map: each is held under one name.
        assertEquals(DatasetField.list("l", true, LONG_VALUE), DatasetField.list("l", true, LONG_VALUE.withName("other")));
        assertNotEquals(a, a.withNullability(false));
        assertNotEquals(a, a.withName("other"));
    }

    private static DatasetField tree() {
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField tags = DatasetField.list("tags", true, DatasetField.value("t", DataType.KEYWORD, true));
        Map<String, DatasetField> fields = new LinkedHashMap<>();
        for (DatasetField field : List.of(attrs, tags, DatasetField.value(new StringBuilder("sku").toString(), DataType.KEYWORD, true))) {
            fields.put(field.name(), field);
        }
        return DatasetField.list("items", true, DatasetField.struct("e", true, fields));
    }

    public void testRenamingAndNullabilityKeepTheKind() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.list("renamed", true, LONG_VALUE), list.withName("renamed"));
        assertEquals(DatasetField.list("l", false, LONG_VALUE), list.withNullability(false));
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.withName("renamed").withNullability(false).kind());
    }

    /** A value is named by its type, and a struct, a list or a map by its kind. */
    public void testTypeName() {
        DatasetField struct = DatasetField.struct("s", true, Map.of("n", LONG_VALUE));
        assertEquals("long", LONG_VALUE.typeName());
        assertEquals("unsupported", DatasetField.value("raw", DataType.UNSUPPORTED, true).typeName());
        assertEquals("struct", struct.typeName());
        assertEquals("list", DatasetField.list("l", true, struct).typeName());
        assertEquals("map", DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE).typeName());
    }

    /** A child field is named by its path below the element, through structs; a value keeps its own name. */
    public void testChildFields() {
        DatasetField code = DatasetField.value("code", DataType.KEYWORD, true);
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", code));
        DatasetField sku = LONG_VALUE.withName("sku");
        DatasetField element = DatasetField.struct("e", true, Map.of("sku", sku, "meta", meta));
        DatasetField items = DatasetField.list("items", true, element);
        assertThat(items.childFields(), equalTo(Map.of("meta.code", List.of(code), "sku", List.of(sku))));
        assertThat(items.childFields().keySet(), contains("meta.code", "sku"));
    }

    /** Only a list of structs has child fields: its element, a map, a list of values and a value have none. */
    public void testOnlyAListOfStructsHasChildFields() {
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", DatasetField.value("code", DataType.KEYWORD, true)));
        DatasetField items = DatasetField.list("items", true, meta);
        assertTrue(items.isListOfStructs());
        assertFalse(items.childFields().isEmpty());
        for (DatasetField other : List.of(
            elementOf(items),
            DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), meta),
            DatasetField.list("tags", true, LONG_VALUE),
            DatasetField.list("lists", true, items),
            LONG_VALUE
        )) {
            assertFalse(other.name(), other.isListOfStructs());
            assertTrue(other.name(), other.childFields().isEmpty());
            assertNull(other.name(), other.childType("code"));
        }
    }

    /** A field with a dot in its name can have the path of another. Both are there, for the caller to decide. */
    public void testChildFieldsWithOnePath() {
        DatasetField b = DatasetField.value("b", DataType.LONG, true);
        DatasetField dotted = DatasetField.value("a.b", DataType.KEYWORD, true);
        DatasetField a = DatasetField.struct("a", true, Map.of("b", b));
        DatasetField element = DatasetField.struct("e", true, Map.of("a", a, "a.b", dotted, "c", LONG_VALUE.withName("c")));
        DatasetField items = DatasetField.list("items", true, element);
        assertThat(items.childFields().keySet(), contains("a.b", "c"));
        assertThat(items.childFields().get("a.b"), containsInAnyOrder(b, dotted));
    }

    public void testChildFieldsStopAtAnInnerList() {
        DatasetField tags = DatasetField.list("tags", true, DatasetField.struct("t", true, Map.of("x", LONG_VALUE.withName("x"))));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("tags", tags)));
        assertThat(items.childFields(), equalTo(Map.of("tags", List.of(tags))));
    }

    public void testChildFieldsStopAtAnInnerMap() {
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("attrs", attrs)));
        assertThat(items.childFields(), equalTo(Map.of("attrs", List.of(attrs))));
    }

    /** The element of a field that is a list, which only a {@link DatasetField.ListField} has. */
    private static DatasetField elementOf(DatasetField list) {
        return ((DatasetField.ListField) list).element();
    }
}
