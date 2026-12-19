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
import java.util.Set;

import static org.hamcrest.Matchers.anEmptyMap;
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
        ListDatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.list("renamed", true, LONG_VALUE), list.withName("renamed"));
    }

    /** A field renamed to its own name, or given the nullability it has, is the same field and not a copy. */
    public void testUnchangedNameOrNullabilityGivesTheSameField() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, false);
        for (DatasetField field : List.of(
            LONG_VALUE,
            DatasetField.struct("s", false, Map.of("n", LONG_VALUE)),
            DatasetField.list("l", true, LONG_VALUE),
            DatasetField.map("m", false, key, LONG_VALUE)
        )) {
            assertThat(field.typeName(), field.withName(field.name()), sameInstance(field));
            assertThat(field.typeName(), field.withNullability(field.nullable()), sameInstance(field));
        }
    }

    /** {@code withNullability} sets nullability either way and keeps the name, type and children. */
    public void testWithNullability() {
        Map<String, DatasetField> children = Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true));
        DatasetField items = DatasetField.struct("items", false, children);

        assertThat(items.withNullability(true), equalTo(DatasetField.struct("items", true, children)));
        assertThat(items.withNullability(true).withNullability(false), equalTo(items));
        assertFalse(items.nullable());
        ListDatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.list("l", false, LONG_VALUE), list.withNullability(false));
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
        ListDatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("addr", addr, "id", leaf)));
        assertThat(
            HeapEstimates.columnBytes(items),
            equalTo(
                HeapEstimates.columnBytes(5) + HeapEstimates.columnBytes(items.element().name().length()) + HeapEstimates.columnBytes(4)
                    + HeapEstimates.columnBytes(4) + HeapEstimates.columnBytes(2)
            )
        );
        // A map is charged its own name and its key's and its value's.
        assertThat(
            HeapEstimates.columnBytes(DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, false), leaf)),
            equalTo(
                HeapEstimates.columnBytes(1) + HeapEstimates.columnBytes(DatasetField.KEY_NAME.length()) + HeapEstimates.columnBytes(
                    DatasetField.VALUE_NAME.length()
                )
            )
        );
    }

    private static final long VALUE_SHELL = RamUsageEstimator.shallowSizeOfInstance(ValueDatasetField.class);
    private static final long STRUCT_SHELL = RamUsageEstimator.shallowSizeOfInstance(StructDatasetField.class);
    private static final long LIST_SHELL = RamUsageEstimator.shallowSizeOfInstance(ListDatasetField.class);
    private static final long MAP_SHELL = RamUsageEstimator.shallowSizeOfInstance(MapDatasetField.class);

    /**
     * {@link HeapEstimates#fieldBytes} is the record of the field's own class and its name and, recursively, each child. A
     * struct is charged the entries of the map it holds; a list holds its element without one.
     */
    public void testFieldBytesIncludesChildrenRecursively() {
        DatasetField leaf = DatasetField.value("id", DataType.LONG, true);
        assertThat(HeapEstimates.fieldBytes(leaf), equalTo(VALUE_SHELL + HeapEstimates.stringBytes("id")));

        DatasetField city = DatasetField.value("city", DataType.KEYWORD, true);
        DatasetField addr = DatasetField.struct("addr", true, Map.of("city", city));
        ListDatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("addr", addr, "id", leaf)));
        long addrBytes = STRUCT_SHELL + HeapEstimates.stringBytes("addr") + HeapEstimates.mapShapeBytes(addr.children()) + HeapEstimates
            .fieldBytes(city);
        DatasetField element = items.element();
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
        assertThat(struct, instanceOf(StructDatasetField.class));
        assertEquals(DataType.OBJECT, struct.dataType());
        assertTrue(DatasetField.struct("s", true, Map.of()).children().isEmpty());
    }

    public void testListHasItsElementAsItsOneChild() {
        ListDatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DataType.UNSUPPORTED, list.dataType());
        assertEquals(1, list.children().size());
        assertEquals(LONG_VALUE.withName(DatasetField.ELEMENT_NAME), list.element());
        assertEquals(Map.of(DatasetField.ELEMENT_NAME, list.element()), list.children());
    }

    public void testMapHasItsKeyAndItsValueAsItsChildren() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, true);
        MapDatasetField map = DatasetField.map("m", true, key, LONG_VALUE);
        assertEquals(DataType.UNSUPPORTED, map.dataType());
        assertEquals(2, map.children().size());
        assertEquals(key.withName(DatasetField.KEY_NAME), map.key());
        assertEquals(LONG_VALUE.withName(DatasetField.VALUE_NAME), map.value());
        assertEquals(Map.of(DatasetField.KEY_NAME, map.key(), DatasetField.VALUE_NAME, map.value()), map.children());
    }

    /** A struct may hold a field named as a list's element is. The class tells the struct from the list. */
    public void testStructFieldNamedAsAListsElementIsNotAList() {
        ListDatasetField list = DatasetField.list("x", true, LONG_VALUE);
        String elementName = list.element().name();
        DatasetField struct = DatasetField.struct("x", true, Map.of(elementName, list.element()));
        assertThat(struct, instanceOf(StructDatasetField.class));
        assertEquals(list.children(), struct.children());
        assertNotEquals(list, struct);
    }

    /**
     * Only a {@link ListDatasetField} has an {@code element()} and only a {@link MapDatasetField} a {@code key()}
     * and a {@code value()}, so asking another kind for one does not compile, and neither does a value with children, a list
     * with no element or two, or a struct that is not an object. What is left to check is that each factory gives its class.
     */
    public void testEachFactoryGivesItsClass() {
        // A struct's field may have the name a list's element has: that does not make the struct a list.
        DatasetField named = LONG_VALUE.withName(DatasetField.ELEMENT_NAME);
        Map<DatasetField, Class<? extends DatasetField>> classes = Map.of(
            LONG_VALUE,
            ValueDatasetField.class,
            DatasetField.struct("s", true, Map.of(named.name(), named)),
            StructDatasetField.class,
            DatasetField.list("l", true, LONG_VALUE),
            ListDatasetField.class,
            DatasetField.map("m", true, LONG_VALUE, LONG_VALUE),
            MapDatasetField.class
        );
        classes.forEach((field, fieldClass) -> {
            assertThat(field, instanceOf(fieldClass));
            assertThat(field.withName("renamed").withNullability(field.nullable() == false), instanceOf(fieldClass));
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
        assertNotNull(field.name(), field.typeName());
        assertNotNull(field.name(), field.children());
        switch (field) {
            case ValueDatasetField value -> assertTrue(value.children().isEmpty());
            case StructDatasetField struct -> assertEquals(struct.fields(), struct.children());
            case ListDatasetField list -> assertEquals(DatasetField.ELEMENT_NAME, list.element().name());
            case MapDatasetField map -> {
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

    /** A struct stays only for the children kept below it, never for its own name. A list or a map is one child. */
    public void testWithChildFields() {
        DatasetField code = LONG_VALUE.withName("code");
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", code, "at", LONG_VALUE.withName("at")));
        DatasetField tags = DatasetField.list("tags", true, LONG_VALUE.withName("e"));
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        ListDatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("meta", meta, "tags", tags, "attrs", attrs, "sku", LONG_VALUE.withName("sku")))
        );

        ListDatasetField narrowed = items.withChildFields(Set.of("meta.code", "tags", "sku")::contains);
        assertThat(narrowed.element().children().keySet(), containsInAnyOrder("meta", "tags", "sku"));
        assertThat(narrowed.element().children().get("meta").children().keySet(), contains("code"));
        assertEquals(tags, narrowed.element().children().get("tags"));
        // keep sees the same paths that childFields() returns
        assertEquals(Set.of("meta.code", "tags", "sku"), narrowed.childFields().keySet());
        // A struct's own path keeps nothing. Neither does a path into a list or a map, such as attrs._key
        assertThat(items.withChildFields(Set.of("meta", "tags._element", "attrs._key")::contains).element().children(), anEmptyMap());
    }

    /** A struct with no child left is dropped, however deep the accepted path pointed into it. */
    public void testWithChildFieldsKeepsNoEmptyStruct() {
        DatasetField inner = DatasetField.struct("b", true, Map.of("c", LONG_VALUE.withName("c")));
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField outer = DatasetField.struct("a", true, Map.of("m", map, "b", inner));
        ListDatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("a", outer, "qty", LONG_VALUE.withName("qty")))
        );
        for (String name : List.of("a.m._key", "a.b", "a")) {
            ListDatasetField narrowed = items.withChildFields(Set.of("qty", name)::contains);
            assertThat(name, narrowed.element().children().keySet(), contains("qty"));
            assertEquals(name, narrowed, narrowed.withChildFields(Set.of("qty", name)::contains));
        }
    }

    public void testWithChildFieldsAlwaysKeepsTheElementAndLeavesAListOfValuesAlone() {
        ListDatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("sku", LONG_VALUE.withName("sku")))
        );
        ListDatasetField none = items.withChildFields(path -> false);
        assertThat(none.element(), instanceOf(StructDatasetField.class));
        assertThat(none.element().children(), anEmptyMap());
        ListDatasetField numbers = DatasetField.list("numbers", true, LONG_VALUE.withName("e"));
        assertSame(numbers, numbers.withChildFields(path -> false));
    }

    /** A field named {@code a.b} and the field {@code b} in the struct {@code a} share a path. Both stay or neither does. */
    public void testWithChildFieldsWhenANameHoldsADot() {
        DatasetField inA = LONG_VALUE.withName("b");
        DatasetField dotted = LONG_VALUE.withName("a.b");
        ListDatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct(
                "e",
                true,
                Map.of("a", DatasetField.struct("a", true, Map.of("b", inA)), "a.b", dotted, "c", LONG_VALUE.withName("c"))
            )
        );
        assertThat(items.withChildFields("a.b"::equals).element().children().keySet(), containsInAnyOrder("a", "a.b"));
        assertThat(items.withChildFields("c"::equals).element().children().keySet(), contains("c"));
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
        ListDatasetField items = DatasetField.list("items", true, element);
        assertThat(items.childFields(), equalTo(Map.of("meta.code", List.of(code), "sku", List.of(sku))));
        assertThat(items.childFields().keySet(), contains("meta.code", "sku"));
    }

    /** Only a list of structs has child fields: a map, a list of values and a list of lists have none. */
    public void testOnlyAListOfStructsHasChildFields() {
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", DatasetField.value("code", DataType.KEYWORD, true)));
        ListDatasetField items = DatasetField.list("items", true, meta);
        assertTrue(items.isListOfStructs());
        assertTrue(items.isCollection());
        assertFalse(items.childFields().isEmpty());
        for (NestedDatasetField other : List.of(
            DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), meta),
            DatasetField.list("tags", true, LONG_VALUE),
            DatasetField.list("lists", true, items)
        )) {
            assertFalse(other.name(), other.isListOfStructs());
            assertFalse(other.name(), other.isCollection());
            assertTrue(other.name(), other.childFields().isEmpty());
            assertNull(other.name(), other.childType("code"));
        }
        for (DatasetField other : List.of(items.element(), LONG_VALUE)) {
            assertFalse(other.name(), other.isCollection());
        }
    }

    /** A field with a dot in its name can have the path of another. Both are there, for the caller to decide. */
    public void testChildFieldsWithOnePath() {
        DatasetField b = DatasetField.value("b", DataType.LONG, true);
        DatasetField dotted = DatasetField.value("a.b", DataType.KEYWORD, true);
        DatasetField a = DatasetField.struct("a", true, Map.of("b", b));
        DatasetField element = DatasetField.struct("e", true, Map.of("a", a, "a.b", dotted, "c", LONG_VALUE.withName("c")));
        ListDatasetField items = DatasetField.list("items", true, element);
        assertThat(items.childFields().keySet(), contains("a.b", "c"));
        assertThat(items.childFields().get("a.b"), containsInAnyOrder(b, dotted));
    }

    public void testChildFieldsStopAtAnInnerList() {
        DatasetField tags = DatasetField.list("tags", true, DatasetField.struct("t", true, Map.of("x", LONG_VALUE.withName("x"))));
        ListDatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("tags", tags)));
        assertThat(items.childFields(), equalTo(Map.of("tags", List.of(tags))));
    }

    public void testChildFieldsStopAtAnInnerMap() {
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        ListDatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("attrs", attrs)));
        assertThat(items.childFields(), equalTo(Map.of("attrs", List.of(attrs))));
    }
}
