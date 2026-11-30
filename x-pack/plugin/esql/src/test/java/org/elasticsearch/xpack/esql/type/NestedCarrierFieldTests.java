/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedCarrierField;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class NestedCarrierFieldTests extends ESTestCase {

    public void testEqualityCoversPathLeafAndRole() {
        NestedCarrierField values = new NestedCarrierField("c", DataType.KEYWORD, "items", "sku", NestedCarrierField.Role.VALUES);
        assertThat(values, equalTo(new NestedCarrierField("c", DataType.KEYWORD, "items", "sku", NestedCarrierField.Role.VALUES)));
        assertThat(
            values.hashCode(),
            equalTo(new NestedCarrierField("c", DataType.KEYWORD, "items", "sku", NestedCarrierField.Role.VALUES).hashCode())
        );
        assertThat(values, not(equalTo(new NestedCarrierField("c", DataType.KEYWORD, "parts", "sku", NestedCarrierField.Role.VALUES))));
        assertThat(values, not(equalTo(new NestedCarrierField("c", DataType.KEYWORD, "items", "qty", NestedCarrierField.Role.VALUES))));
        assertThat(values, not(equalTo(new NestedCarrierField("c", DataType.KEYWORD, "items", "sku", NestedCarrierField.Role.COUNTS))));
        assertThat(values, not(equalTo(new EsField("c", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE))));
    }

    /** Only the element counts belong to no leaf. */
    public void testLeafMatchesRole() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new NestedCarrierField("c", DataType.INTEGER, "items", "sku", NestedCarrierField.Role.ELEMENTS)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new NestedCarrierField("c", DataType.INTEGER, "items", null, NestedCarrierField.Role.COUNTS)
        );
    }

    /** It exists only in the plan of the node that reads, so it never crosses the wire. */
    public void testNeverSerialized() {
        NestedCarrierField elements = new NestedCarrierField("c", DataType.INTEGER, "items", null, NestedCarrierField.Role.ELEMENTS);
        UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> elements.writeTo(new BytesStreamOutput())
        );
        assertThat(e.getMessage(), containsString("only in the plan of the node that reads"));
    }

    public void testCopiesStayCarriers() {
        NestedCarrierField values = new NestedCarrierField("c", DataType.KEYWORD, "items", "sku", NestedCarrierField.Role.VALUES);
        assertThat(
            values.withDataType(DataType.TEXT),
            equalTo(new NestedCarrierField("c", DataType.TEXT, "items", "sku", NestedCarrierField.Role.VALUES))
        );
        assertThat(values.withProperties(Map.of()), equalTo(values));
    }
}
