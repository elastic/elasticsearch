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
import java.util.Set;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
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
        assertEquals(LONG_VALUE.withName(list.element().name()), list.element());
    }

    public void testMapHasItsKeyAndItsValueAsItsChildren() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, true);
        DatasetField map = DatasetField.map("m", true, key, LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.kind());
        assertEquals(DataType.UNSUPPORTED, map.dataType());
        assertEquals(2, map.children().size());
        assertEquals(DataType.KEYWORD, map.key().dataType());
        assertEquals(DataType.LONG, map.value().dataType());
    }

    /** A struct may hold a field named as a list's element is. The kind tells the struct from the list. */
    public void testStructFieldNamedAsAListsElementIsNotAList() {
        DatasetField list = DatasetField.list("x", true, LONG_VALUE);
        String elementName = list.element().name();
        DatasetField struct = DatasetField.struct("x", true, Map.of(elementName, list.element()));
        assertEquals(DatasetField.Kind.STRUCT, struct.kind());
        assertEquals(list.children(), struct.children());
        assertNotEquals(list, struct);
    }

    public void testOnlyAListHasAnElementAndOnlyAMapAKeyAndAValue() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        DatasetField map = DatasetField.map("m", true, LONG_VALUE, LONG_VALUE);
        // A struct's field may have the name a list's element has: it is not the struct's element.
        DatasetField named = LONG_VALUE.withName(DatasetField.ELEMENT_NAME);
        DatasetField struct = DatasetField.struct("s", true, Map.of(named.name(), named));
        assertNull(struct.element());
        assertNull(LONG_VALUE.element());
        assertNull(map.element());
        assertNull(list.key());
        assertNull(list.value());
    }

    public void testRenamingAndNullabilityKeepTheKind() {
        DatasetField list = DatasetField.list("l", true, LONG_VALUE);
        assertEquals(DatasetField.list("renamed", true, LONG_VALUE), list.withName("renamed"));
        assertEquals(DatasetField.list("l", false, LONG_VALUE), list.withNullability(false));
        DatasetField map = DatasetField.map("m", true, DatasetField.value("k", DataType.KEYWORD, true), LONG_VALUE);
        assertEquals(DatasetField.Kind.MAP, map.withName("renamed").withNullability(false).kind());
    }

    /** A struct stays only for the children kept below it, never for its own name. A list or a map is one child. */
    public void testWithChildFields() {
        DatasetField code = LONG_VALUE.withName("code");
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", code, "at", LONG_VALUE.withName("at")));
        DatasetField tags = DatasetField.list("tags", true, LONG_VALUE.withName("e"));
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("meta", meta, "tags", tags, "attrs", attrs, "sku", LONG_VALUE.withName("sku")))
        );

        DatasetField narrowed = items.withChildFields(Set.of("meta.code", "tags", "sku")::contains);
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
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("a", outer, "qty", LONG_VALUE.withName("qty")))
        );
        for (String name : List.of("a.m._key", "a.b", "a")) {
            DatasetField narrowed = items.withChildFields(Set.of("qty", name)::contains);
            assertThat(name, narrowed.element().children().keySet(), contains("qty"));
            assertEquals(name, narrowed, narrowed.withChildFields(Set.of("qty", name)::contains));
        }
    }

    public void testWithChildFieldsAlwaysKeepsTheElementAndLeavesOtherFieldsAlone() {
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("sku", LONG_VALUE.withName("sku"))));
        DatasetField none = items.withChildFields(path -> false);
        assertEquals(DatasetField.Kind.STRUCT, none.element().kind());
        assertThat(none.element().children(), anEmptyMap());
        DatasetField numbers = DatasetField.list("numbers", true, LONG_VALUE.withName("e"));
        assertSame(numbers, numbers.withChildFields(path -> false));
        DatasetField struct = DatasetField.struct("s", true, Map.of("sku", LONG_VALUE.withName("sku")));
        assertSame(struct, struct.withChildFields(path -> false));
    }

    /** A field named {@code a.b} and the field {@code b} in the struct {@code a} share a path. Both stay or neither does. */
    public void testWithChildFieldsWhenANameHoldsADot() {
        DatasetField inA = LONG_VALUE.withName("b");
        DatasetField dotted = LONG_VALUE.withName("a.b");
        DatasetField items = DatasetField.list(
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
            items.element(),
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

    /** Pruning keeps the fields the paths name, and the structs on the way down to them, as the dataset describes them. */
    public void testPrunedToChildPathsKeepsOnlyTheNamedFields() {
        DatasetField sku = DatasetField.value("sku", DataType.KEYWORD, false);
        DatasetField qty = DatasetField.value("qty", DataType.LONG, true);
        DatasetField w = DatasetField.value("w", DataType.DOUBLE, false);
        DatasetField dims = DatasetField.struct("dims", false, Map.of("w", w));
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", false, Map.of("sku", sku, "qty", qty, "dims", dims))
        );

        DatasetField pruned = items.prunedToChildPaths(List.of("dims.w"));
        assertThat(pruned.name(), equalTo("items"));
        assertThat(pruned.kind(), equalTo(DatasetField.Kind.LIST));
        assertTrue(pruned.nullable());
        assertThat(pruned.childFields(), equalTo(Map.of("dims.w", List.of(w))));
        DatasetField prunedDims = pruned.element().children().get("dims");
        assertThat(prunedDims.nullable(), equalTo(dims.nullable()));
        assertThat(prunedDims.kind(), equalTo(DatasetField.Kind.STRUCT));
        assertThat(prunedDims.children().get("w"), sameInstance(w));

        assertThat(items.prunedToChildPaths(List.of("sku", "dims.w")).childFields().keySet(), contains("dims.w", "sku"));
        assertThat(items.prunedToChildPaths(List.of("sku", "qty", "dims.w")), equalTo(items));
    }

    /** The element keeps its own name and nullability, so a list whose body reads nothing is the list with an empty element. */
    public void testPrunedToChildPathsWithNoPathsKeepsAnEmptyElement() {
        DatasetField element = DatasetField.struct("e", false, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)));
        DatasetField pruned = DatasetField.list("items", false, element).prunedToChildPaths(List.of());
        assertThat(pruned.element().name(), equalTo(DatasetField.ELEMENT_NAME));
        assertFalse(pruned.element().nullable());
        assertTrue(pruned.element().children().isEmpty());
        assertTrue(pruned.childFields().isEmpty());
    }

    /** A path the element does not have, and a struct left with nothing below it, keep nothing. */
    public void testPrunedToChildPathsDropsUnknownPathsAndEmptyStructs() {
        DatasetField meta = DatasetField.struct("meta", true, Map.of("code", DatasetField.value("code", DataType.KEYWORD, true)));
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("meta", meta)));
        for (List<String> paths : List.of(List.of("absent"), List.of("meta"), List.of("meta.absent"), List.of("meta.code.deeper"))) {
            DatasetField pruned = items.prunedToChildPaths(paths);
            assertThat(paths.toString(), pruned.element().children(), equalTo(Map.of()));
        }
    }

    /** An inner list or map is a child field of its own, so a path names it rather than anything below it. */
    public void testPrunedToChildPathsKeepsAnInnerListWhole() {
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("p", true, Map.of("pn", LONG_VALUE.withName("pn"))));
        DatasetField attrs = DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE);
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("parts", parts, "attrs", attrs)));
        DatasetField pruned = items.prunedToChildPaths(List.of("parts"));
        assertThat(pruned.element().children(), equalTo(Map.of("parts", parts)));
        assertThat(pruned.element().children().get("parts"), sameInstance(parts));

        // A path that reaches inside the inner list is no child field of this one, so it keeps nothing.
        assertThat(items.prunedToChildPaths(List.of("parts.pn")).element().children(), equalTo(Map.of()));
        assertThat(items.prunedToChildPaths(List.of("attrs._key")).element().children(), equalTo(Map.of()));
    }

    /** A path two fields share keeps both: which one a query may read is decided where it is read. */
    public void testPrunedToChildPathsKeepsEveryFieldOfASharedPath() {
        DatasetField b = DatasetField.value("b", DataType.LONG, true);
        DatasetField dotted = DatasetField.value("a.b", DataType.KEYWORD, true);
        DatasetField element = DatasetField.struct("e", true, Map.of("a", DatasetField.struct("a", true, Map.of("b", b)), "a.b", dotted));
        DatasetField pruned = DatasetField.list("items", true, element).prunedToChildPaths(List.of("a.b"));
        assertThat(pruned.childFields().get("a.b"), containsInAnyOrder(b, dotted));
    }

    public void testPrunedToChildPathsRefusesWhatIsNotAListOfStructs() {
        for (DatasetField other : List.of(
            LONG_VALUE,
            DatasetField.struct("s", true, Map.of("n", LONG_VALUE)),
            DatasetField.list("tags", true, LONG_VALUE),
            DatasetField.map("attrs", true, DatasetField.value("k", DataType.KEYWORD, false), LONG_VALUE)
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> other.prunedToChildPaths(List.of("n")));
            assertThat(e.getMessage(), equalTo("field [" + other.name() + "] is not a list of structs"));
        }
    }
}
