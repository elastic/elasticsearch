/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;

import java.util.Map;

/** Columns to expand, shared by the planner tests and the reader tests. */
public final class ExpandedColumnsFixtures {

    private ExpandedColumnsFixtures() {}

    /** {@code items}, a list of structs whose element has one field, {@code qty}. */
    public static ListDatasetField itemsWithQty(DataType qtyType) {
        return listOfStructs("items", "qty", qtyType);
    }

    /** A list of structs named {@code name} whose element has one field, {@code child}. */
    public static ListDatasetField listOfStructs(String name, String child, DataType childType) {
        return DatasetField.list(
            name,
            true,
            DatasetField.struct("element", true, Map.of(child, DatasetField.value(child, childType, true)))
        );
    }
}
