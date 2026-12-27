/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Map;

public class ExpansionRequestTests extends ESTestCase {

    private static final DatasetField QTY = DatasetField.value("qty", DataType.LONG, true);
    private static final DatasetField AMOUNT = DatasetField.value("amount", DataType.DOUBLE, true);

    public void testChildrenAreNamedAsAProjectionNamesThem() {
        DatasetField price = DatasetField.struct("price", true, Map.of("amount", AMOUNT));
        ExpansionRequest request = ExpansionRequest.of(listOf(Map.of("qty", QTY, "price", price)));
        assertEquals("orders.items", request.column());
        assertEquals(List.of("orders.items.price.amount", "orders.items.qty"), List.copyOf(request.children().keySet()));
        assertEquals(AMOUNT.withName("orders.items.price.amount"), request.children().get("orders.items.price.amount"));
        assertTrue(request.produces("orders.items"));
        assertTrue(request.produces("orders.items.qty"));
        assertFalse(request.produces("orders.items.price"));
        assertFalse(request.produces("orders.id"));
        // A name below the list is covered whether it is read or not; a name that only starts the same way is not.
        assertTrue(request.covers("orders.items"));
        assertTrue(request.covers("orders.items.price"));
        assertFalse(request.covers("orders.items2"));
        assertFalse(request.covers("orders.id"));
    }

    public void testReadingKeepsTheNamedChildren() {
        DatasetField price = DatasetField.value("price", DataType.DOUBLE, true);
        ExpansionRequest request = ExpansionRequest.of(listOf(Map.of("qty", QTY, "price", price)));
        String list = request.column();
        ExpansionRequest some = request.reading(List.of(list + ".qty", "other"));
        assertEquals(List.of(list + ".qty"), List.copyOf(some.children().keySet()));
        ExpansionRequest none = request.reading(List.of());
        assertEquals(list, none.column());
        assertTrue(none.children().isEmpty());
        assertEquals(2, request.children().size());
    }

    /** As for a count. */
    public void testNoChildren() {
        assertEquals(Map.of(), ExpansionRequest.of(listOf(Map.of())).children());
    }

    public void testOnlyAListOfStructsIsExpanded() {
        DatasetField map = DatasetField.map("items", true, DatasetField.value("k", DataType.KEYWORD, true), QTY);
        for (DatasetField column : List.of(QTY, map, DatasetField.list("items", true, QTY))) {
            Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(column));
            assertEquals("cannot expand [" + column.name() + "]: only a list of structs can be expanded", e.getMessage());
        }
    }

    /** A chain refuses what the plain request does, where it starts and in each list inside. */
    public void testChainRefusesWhatIsNoListOfStructs() {
        DatasetField map = DatasetField.map("items", true, DatasetField.value("k", DataType.KEYWORD, true), QTY);
        for (DatasetField column : List.of(QTY, map, DatasetField.list("items", true, QTY))) {
            Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(column));
            assertEquals("cannot expand [" + column.name() + "]: only a list of structs can be expanded", e.getMessage());
        }
    }

    public void testChainRefusesTwoFieldsOfOnePath() {
        DatasetField nested = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField dotted = DatasetField.value("a.b", DataType.LONG, true);
        Map<String, DatasetField> twice = Map.of("a", nested, "a.b", dotted);
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(listOf(twice)));
        assertEquals("cannot expand [orders.items]: more than one field has the path [orders.items.a.b]", e.getMessage());
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, twice));
        e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(listOf(Map.of("parts", parts))));
        assertEquals("cannot expand [orders.items.parts]: more than one field has the path [orders.items.parts.a.b]", e.getMessage());
    }

    public void testChildThatIsAListOrAMapIsRefused() {
        DatasetField tags = DatasetField.list("tags", true, DatasetField.value("element", DataType.KEYWORD, true));
        DatasetField map = DatasetField.map("tags", true, DatasetField.value("k", DataType.KEYWORD, true), QTY);
        for (DatasetField child : List.of(tags, map)) {
            DatasetField column = listOf(Map.of("tags", child));
            Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(column));
            assertEquals("cannot expand [orders.items]: [orders.items.tags] is a list or a map", e.getMessage());
        }
    }

    public void testTwoChildrenOfOnePathAreRefused() {
        DatasetField a = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField column = listOf(Map.of("a", a, "a.b", DatasetField.value("a.b", DataType.LONG, true)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(column));
        assertEquals("cannot expand [orders.items]: more than one field has the path [orders.items.a.b]", e.getMessage());
    }

    /** Only {@link ExpansionRequest#ofChain} expands a list inside the element. The plain request refuses it, as any other list. */
    public void testListOfStructsInTheElementIsRefusedUnlessAChainIsAskedFor() {
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("amount", AMOUNT)));
        DatasetField detail = DatasetField.struct("detail", true, Map.of("parts", parts));
        DatasetField column = listOf(Map.of("qty", QTY, "detail", detail));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.of(column));
        assertEquals("cannot expand [orders.items]: [orders.items.detail.parts] is a list or a map", e.getMessage());
        assertEquals("orders.items.detail.parts", ExpansionRequest.ofChain(column).chain().get(1).column());
    }

    /** What the element of an inner list may not hold is refused with the inner list's name. */
    public void testRefusalInsideAnInnerListNamesIt() {
        DatasetField tags = DatasetField.list("tags", true, DatasetField.value("element", DataType.KEYWORD, true));
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("qty", QTY, "tags", tags)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(listOf(Map.of("parts", parts))));
        assertEquals(
            "cannot expand [orders.items.parts]: [orders.items.parts.tags] is a list of values or of lists, or a map",
            e.getMessage()
        );
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField b = DatasetField.list("b", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField both = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("a", a, "b", b)));
        e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(listOf(Map.of("parts", both))));
        assertEquals(
            "cannot expand [orders.items.parts]: [orders.items.parts.a] and [orders.items.parts.b] are both lists of structs",
            e.getMessage()
        );
    }

    public void testListOfStructsInTheElementIsExpandedToo() {
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("amount", AMOUNT)));
        DatasetField detail = DatasetField.struct("detail", true, Map.of("parts", parts));
        ExpansionRequest request = ExpansionRequest.ofChain(listOf(Map.of("qty", QTY, "detail", detail)));
        assertEquals(List.of("orders.items.qty"), List.copyOf(request.children().keySet()));
        assertEquals(2, request.chain().size());
        assertSame(request, request.chain().get(0));
        ExpansionRequest inner = request.chain().get(1);
        assertEquals("orders.items.detail.parts", inner.column());
        assertEquals(List.of("orders.items.detail.parts.amount"), List.copyOf(inner.children().keySet()));
        assertEquals(List.of(inner), inner.chain());
        assertEquals(List.of("orders.items.detail.parts.amount", "orders.items.qty"), List.copyOf(request.allChildren().keySet()));
        assertEquals(inner.children(), inner.allChildren());
        for (String name : List.of("orders.items", "orders.items.qty", "orders.items.detail.parts", "orders.items.detail.parts.amount")) {
            assertTrue(name, request.produces(name));
            assertTrue(name, request.covers(name));
        }
        assertFalse(request.produces("orders.items.detail"));
        assertFalse(inner.produces("orders.items.qty"));
        assertEquals(1, ExpansionRequest.ofChain(listOf(Map.of("qty", QTY))).chain().size());
        assertEquals(1, ExpansionRequest.of(listOf(Map.of("qty", QTY))).chain().size());
    }

    /** The children that are read are narrowed in every list of a chain, and a list with none left is still expanded. */
    public void testReadingNarrowsEveryListOfAChain() {
        DatasetField price = DatasetField.value("price", DataType.DOUBLE, true);
        DatasetField parts = DatasetField.list(
            "parts",
            true,
            DatasetField.struct("element", true, Map.of("amount", AMOUNT, "price", price))
        );
        ExpansionRequest request = ExpansionRequest.ofChain(listOf(Map.of("qty", QTY, "price", price, "parts", parts)));
        ExpansionRequest some = request.reading(List.of("orders.items.qty", "orders.items.parts.amount"));
        assertEquals(List.of("orders.items", "orders.items.parts"), some.chain().stream().map(ExpansionRequest::column).toList());
        assertEquals(List.of("orders.items.qty"), List.copyOf(some.children().keySet()));
        assertEquals(List.of("orders.items.parts.amount"), List.copyOf(some.chain().get(1).children().keySet()));
        assertEquals(List.of("orders.items.parts.amount", "orders.items.qty"), List.copyOf(some.allChildren().keySet()));
        ExpansionRequest outerOnly = request.reading(List.of("orders.items.qty"));
        assertEquals(List.of("orders.items", "orders.items.parts"), outerOnly.chain().stream().map(ExpansionRequest::column).toList());
        assertTrue(outerOnly.chain().get(1).children().isEmpty());
        assertEquals(List.of("orders.items.qty"), List.copyOf(outerOnly.allChildren().keySet()));
    }

    public void testMapInTheElementIsRefusedByAChain() {
        DatasetField map = DatasetField.map("attrs", true, DatasetField.value("key", DataType.KEYWORD, true), QTY);
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> ExpansionRequest.ofChain(listOf(Map.of("qty", QTY, "attrs", map)))
        );
        assertEquals("cannot expand [orders.items]: [orders.items.attrs] is a list of values or of lists, or a map", e.getMessage());
    }

    public void testTwoListsOfStructsInOneElementAreRefused() {
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField b = DatasetField.list("b", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(listOf(Map.of("a", a, "b", b))));
        assertEquals("cannot expand [orders.items]: [orders.items.a] and [orders.items.b] are both lists of structs", e.getMessage());
    }

    public void testListOfListsInTheElementIsRefused() {
        DatasetField inner = DatasetField.list("element", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField column = listOf(Map.of("grid", DatasetField.list("grid", true, inner)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(column));
        assertEquals("cannot expand [orders.items]: [orders.items.grid] is a list of values or of lists, or a map", e.getMessage());
    }

    /** A field with a dot in its name can have the path of a child of the list inside the element. */
    public void testChildOfAnInnerListWithThePathOfAnOuterFieldIsRefused() {
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField column = listOf(Map.of("parts", parts, "parts.qty", DatasetField.value("parts.qty", DataType.LONG, true)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(column));
        assertEquals("cannot expand [orders.items]: more than one field has the path [orders.items.parts.qty]", e.getMessage());
    }

    /** The same for the name of a list inside the list inside the element. */
    public void testInnerListWithThePathOfAnOuterFieldIsRefused() {
        DatasetField b = DatasetField.list("b", true, DatasetField.struct("element", true, Map.of("qty", QTY)));
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("element", true, Map.of("b", b)));
        DatasetField column = listOf(Map.of("a", a, "a.b", DatasetField.value("a.b", DataType.LONG, true)));
        Exception e = expectThrows(IllegalArgumentException.class, () -> ExpansionRequest.ofChain(column));
        assertEquals("cannot expand [orders.items]: more than one field has the path [orders.items.a.b]", e.getMessage());
    }

    private static DatasetField listOf(Map<String, DatasetField> children) {
        return DatasetField.list("orders.items", true, DatasetField.struct("element", true, children));
    }
}
