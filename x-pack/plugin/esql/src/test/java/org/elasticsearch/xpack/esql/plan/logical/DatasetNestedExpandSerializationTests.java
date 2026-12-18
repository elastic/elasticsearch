/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * A {@link DatasetNestedExpand} reads back with its column and the child columns that are lists or maps carrying their fields,
 * so it is equal to the expansion that was written.
 */
public class DatasetNestedExpandSerializationTests extends AbstractLogicalPlanSerializationTests<DatasetNestedExpand> {
    @Override
    protected DatasetNestedExpand createTestInstance() {
        return expand(randomChild(0), randomColumn(), true);
    }

    @Override
    protected DatasetNestedExpand mutateInstance(DatasetNestedExpand instance) throws IOException {
        LogicalPlan child = instance.child();
        DatasetNestedAttribute column = instance.column();
        List<Attribute> expanded = instance.expanded();
        List<String> paths = instance.paths();
        switch (between(0, 2)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            // The same column under a new id
            case 1 -> column = randomColumn();
            case 2 -> {
                // New attributes, so new ids
                DatasetNestedExpand other = expand(child, column, randomBoolean());
                expanded = other.expanded().isEmpty() ? expand(child, column, true).expanded() : other.expanded();
                paths = other.expanded().isEmpty() ? expand(child, column, true).paths() : other.paths();
            }
            default -> throw new UnsupportedOperationException();
        }
        return new DatasetNestedExpand(instance.source(), child, column, expanded, paths);
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    public void testWriteToRefusesNodesWithoutDatasetNestedExpand() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.randomVersionNotSupporting(DatasetNestedExpand.VERSION));
            IOException e = expectThrows(IOException.class, () -> createTestInstance().writeTo(out));
            assertThat(e.getMessage(), containsString("NESTED_EXPAND requires dataset nested expansion transport support"));
        }
    }

    /** A list below the element reads back as a column that carries its field. */
    public void testAListChildKeepsItsField() throws IOException {
        DatasetNestedExpand expand = expand(randomChild(0), randomColumn(), true);
        DatasetNestedExpand copy = copyInstance(expand, TransportVersionUtils.randomVersionSupporting(DatasetNestedExpand.VERSION));
        Attribute parts = copy.expanded().get(copy.paths().indexOf("parts"));
        assertThat(parts, instanceOf(DatasetNestedAttribute.class));
        assertEquals("items.parts", ((DatasetNestedAttribute) parts).fieldPath());
        assertThat(copy.column().childFields().keySet(), hasItem("dims.w"));
        assertEquals(expand, copy);
    }

    /** {@code items}: a list of structs with a value, a struct holding a value, a list of structs and a map. */
    private static DatasetNestedAttribute randomColumn() {
        DatasetField element = DatasetField.struct(
            "element",
            true,
            Map.of(
                "sku",
                DatasetField.value("sku", DataType.KEYWORD, true),
                "dims",
                DatasetField.struct("dims", true, Map.of("w", DatasetField.value("w", DataType.DOUBLE, randomBoolean()))),
                "parts",
                DatasetField.list("parts", true, DatasetField.struct("p", true, Map.of("n", DatasetField.value("n", DataType.LONG, true)))),
                "tags",
                DatasetField.map(
                    "tags",
                    true,
                    DatasetField.value("k", DataType.KEYWORD, false),
                    DatasetField.value("v", DataType.INTEGER, true)
                )
            )
        );
        DatasetField field = DatasetField.list("items", randomBoolean(), element);
        String name = randomBoolean() ? "items" : "renamed";
        return new DatasetNestedAttribute(Source.EMPTY, null, name, field, "items", Nullability.TRUE, null, false);
    }

    /** An expansion of {@code column} into all of its children, or a random part of them. */
    private static DatasetNestedExpand expand(LogicalPlan child, DatasetNestedAttribute column, boolean all) {
        SortedMap<String, Attribute> children = column.children(Source.EMPTY);
        List<Attribute> expanded = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        children.forEach((path, attribute) -> {
            if (all || randomBoolean()) {
                expanded.add(attribute);
                paths.add(path);
            }
        });
        return new DatasetNestedExpand(Source.EMPTY, child, column, expanded, paths);
    }
}
