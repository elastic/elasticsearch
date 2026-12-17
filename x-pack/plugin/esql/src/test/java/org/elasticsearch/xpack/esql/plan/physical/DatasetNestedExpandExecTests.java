/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.DatasetExpansionFixtures;
import org.elasticsearch.xpack.esql.plan.PlanWritables;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

public class DatasetNestedExpandExecTests extends ESTestCase {

    /** The element columns replace the column to expand and come after the child's other columns. */
    public void testOutputReplacesTheColumn() {
        Attribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
        DatasetNestedAttribute items = DatasetExpansionFixtures.itemsColumn();
        ExternalSourceExec scan = scan(List.of(items, id));
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan);

        assertThat(expand.output(), contains(id, expand.expanded().getFirst()));
        assertEquals(items.references(), expand.references());
    }

    /**
     * Filters above it see element rows, so they are no pruning hints for the files. It is gone before row sizes are
     * estimated. It breaks no pipeline.
     */
    public void testIsNoneOfTheMarkersOfAScanOrABreaker() {
        PhysicalPlan expand = DatasetExpansionFixtures.expandItems(scan(List.of(DatasetExpansionFixtures.itemsColumn())));
        assertFalse(expand instanceof RowCountPreserving);
        assertFalse(expand instanceof EstimatesRowSize);
        assertFalse(PipelineBreaker.class.isInstance(expand));
    }

    /** It is never sent: the node that reads the dataset makes it. */
    public void testIsNotSerialized() {
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan(List.of(DatasetExpansionFixtures.itemsColumn())));
        expectThrows(UnsupportedOperationException.class, () -> expand.writeTo(new BytesStreamOutput()));
        expectThrows(UnsupportedOperationException.class, expand::getWriteableName);
        assertThat(PlanWritables.physical().stream().map(e -> e.name).toList(), not(hasItem("DatasetNestedExpandExec")));
    }

    public void testEqualityAndReplaceChild() {
        ExternalSourceExec scan = scan(List.of(DatasetExpansionFixtures.itemsColumn()));
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan);
        assertEquals(expand, expand.replaceChild(scan));
        assertEquals(expand.hashCode(), expand.replaceChild(scan).hashCode());
        assertNotEquals(expand, DatasetExpansionFixtures.expandItems(scan));
    }

    private static ExternalSourceExec scan(List<Attribute> attributes) {
        return new ExternalSourceExec(Source.EMPTY, "file:///ds.parquet", "parquet", attributes, Map.of(), Map.of(), null);
    }
}
