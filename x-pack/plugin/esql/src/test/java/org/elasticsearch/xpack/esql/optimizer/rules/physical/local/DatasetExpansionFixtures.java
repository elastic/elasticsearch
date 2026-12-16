/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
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
 * A dataset's column to expand, {@code items}, a list of structs with {@code qty}, and its expansion as a step of its own
 * above a scan. The rule tests use it to show what each rule does while the expansion is not yet in the scan.
 */
public final class DatasetExpansionFixtures {
    public static final DatasetField ITEMS = DatasetField.list(
        "items",
        true,
        DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true)))
    );

    private DatasetExpansionFixtures() {}

    /** A new attribute for the column to expand, as a dataset's scan outputs it. */
    public static DatasetFieldAttribute itemsColumn() {
        return new DatasetFieldAttribute(Source.EMPTY, null, "items", ITEMS, Nullability.TRUE, null, false);
    }

    /** {@code NESTED_EXPAND items} above {@code child}, which outputs {@code items}, adding {@code items.qty}. */
    public static DatasetNestedExpandExec expandItems(PhysicalPlan child) {
        DatasetFieldAttribute items = (DatasetFieldAttribute) child.output()
            .stream()
            .filter(a -> a.name().equals("items"))
            .findFirst()
            .orElseThrow();
        Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        return new DatasetNestedExpandExec(Source.EMPTY, child, items, List.of(qty), List.of("qty"));
    }
}
