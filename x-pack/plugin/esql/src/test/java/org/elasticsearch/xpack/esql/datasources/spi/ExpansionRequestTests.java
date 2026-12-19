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

    private static ListDatasetField listOf(Map<String, DatasetField> children) {
        return DatasetField.list("orders.items", true, DatasetField.struct("element", true, children));
    }
}
