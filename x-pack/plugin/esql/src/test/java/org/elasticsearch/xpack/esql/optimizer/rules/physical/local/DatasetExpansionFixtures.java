/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;
import java.util.Map;

/**
 * A dataset's column to expand, {@code items}: a list of structs with one field, {@code qty}. Also its expansion as a separate
 * step above a scan. The rule tests use these to show what each rule does before the expansion moves into the scan.
 */
public final class DatasetExpansionFixtures {
    public static final DatasetField ITEMS = DatasetField.list(
        "items",
        true,
        DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true)))
    );

    private DatasetExpansionFixtures() {}

    /** A new attribute for the column to expand, as a dataset's scan outputs it. */
    public static DatasetNestedAttribute itemsColumn() {
        return new DatasetNestedAttribute(Source.EMPTY, null, "items", ITEMS, "items", Nullability.TRUE, null, false);
    }

    /** {@code NESTED_EXPAND items} above {@code child}, which must output {@code items}. The expansion adds {@code items.qty}. */
    public static DatasetNestedExpandExec expandItems(PhysicalPlan child) {
        DatasetNestedAttribute items = (DatasetNestedAttribute) child.output()
            .stream()
            .filter(a -> a.name().equals("items"))
            .findFirst()
            .orElseThrow();
        Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        return new DatasetNestedExpandExec(Source.EMPTY, child, items, List.of(qty), List.of("qty"));
    }
}
