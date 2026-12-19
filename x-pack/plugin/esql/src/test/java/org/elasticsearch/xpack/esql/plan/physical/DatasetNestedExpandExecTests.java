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

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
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

    /** Filters above it see element rows, so they are no pruning hints for the files. */
    public void testIsNotRowCountPreserving() {
        PhysicalPlan expand = DatasetExpansionFixtures.expandItems(scan(List.of(DatasetExpansionFixtures.itemsColumn())));
        assertThat(expand, not(instanceOf(RowCountPreserving.class)));
    }

    /**
     * Row sizes are estimated after the local physical optimizer, so a plan can still hold the expansion then. No operator
     * runs it, so it adds nothing to the estimate: the estimate passes over it and sizes the scan below.
     */
    public void testRowSizeEstimationPassesOverIt() {
        ExternalSourceExec scan = scan(List.of(DatasetExpansionFixtures.itemsColumn()));
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan);

        PhysicalPlan estimated = EstimatesRowSize.estimateRowSize(0, expand);

        DatasetNestedExpandExec kept = as(estimated, DatasetNestedExpandExec.class);
        assertEquals(expand.column(), kept.column());
        assertEquals(expand.expanded(), kept.expanded());
        ExternalSourceExec sized = as(kept.child(), ExternalSourceExec.class);
        assertEquals(EstimatesRowSize.estimateRowSize(0, scan), sized);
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

    /** Each of the four parts takes part in equality: a copy that differs in one of them is not equal. */
    public void testEachPartTakesPartInEquality() {
        DatasetNestedAttribute items = DatasetExpansionFixtures.itemsColumn();
        Attribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
        ExternalSourceExec scan = scan(List.of(items, id));
        DatasetNestedExpandExec expand = DatasetExpansionFixtures.expandItems(scan);
        Source source = expand.source();
        List<Attribute> expanded = expand.expanded();
        List<String> paths = expand.paths();

        Map<String, DatasetNestedExpandExec> changed = Map.of(
            "child",
            new DatasetNestedExpandExec(source, scan(List.of(items)), items, expanded, paths),
            "column",
            new DatasetNestedExpandExec(source, scan, DatasetExpansionFixtures.itemsColumn(), expanded, paths),
            "expanded",
            DatasetExpansionFixtures.expandItems(scan),
            "paths",
            new DatasetNestedExpandExec(source, scan, items, expanded, List.of("sku"))
        );
        for (Map.Entry<String, DatasetNestedExpandExec> entry : changed.entrySet()) {
            assertNotEquals(entry.getKey(), expand, entry.getValue());
            assertNotEquals(entry.getKey(), entry.getValue(), expand);
        }
        DatasetNestedExpandExec copy = new DatasetNestedExpandExec(source, scan, items, expanded, paths);
        assertEquals(expand, copy);
        assertEquals(expand.hashCode(), copy.hashCode());
    }

    private static ExternalSourceExec scan(List<Attribute> attributes) {
        return new ExternalSourceExec(Source.EMPTY, "file:///ds.parquet", "parquet", attributes, Map.of(), Map.of(), null);
    }
}
