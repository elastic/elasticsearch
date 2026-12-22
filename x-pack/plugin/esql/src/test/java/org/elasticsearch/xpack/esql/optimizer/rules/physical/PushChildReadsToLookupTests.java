/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * {@link PushChildReadsToLookup#readChildrenAboveEnrich}, which an enrich lookup that cannot load a child by itself needs. The
 * plans that the rule makes are in {@code PushChildReadsToEnrichGoldenTests} and {@code PushChildReadsToLookupJoinGoldenTests}.
 */
public class PushChildReadsToLookupTests extends ESTestCase {
    private final ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD);
    /** A column below the enrich that has the name of the field of the enrich index. */
    private final ReferenceAttribute below = new ReferenceAttribute(Source.EMPTY, "attributes", DataType.KEYWORD);
    private final ReferenceAttribute attributes = new ReferenceAttribute(Source.EMPTY, "attributes", DataType.FLATTENED);
    private final ReferenceAttribute note = new ReferenceAttribute(Source.EMPTY, "note", DataType.KEYWORD);

    /**
     * The enrich returns each map once, under a name that hides nothing, and the children are read from it into the columns
     * that the enrich returned them in.
     */
    public void testReadsChildrenAboveEnrich() {
        Alias zone = child("zone");
        Alias host = child("host");
        EnrichExec enrich = enrich(List.of(zone, note, host));

        PhysicalPlan plan = PushChildReadsToLookup.readChildrenAboveEnrich(enrich);

        ProjectExec project = as(plan, ProjectExec.class);
        assertThat(project.output(), equalTo(enrich.output()));
        EvalExec eval = as(project.child(), EvalExec.class);
        EnrichExec returnsMap = as(eval.child(), EnrichExec.class);

        assertThat(returnsMap.enrichFields(), hasSize(2));
        Alias map = as(returnsMap.enrichFields().get(0), Alias.class);
        assertThat(map.child(), equalTo(attributes));
        assertThat(returnsMap.enrichFields().get(1), equalTo(note));
        assertTrue("the column below the enrich is still there", returnsMap.outputSet().contains(below));

        assertThat(eval.fields(), hasSize(2));
        for (int i = 0; i < 2; i++) {
            Alias moved = List.of(zone, host).get(i);
            Alias read = eval.fields().get(i);
            assertThat(read.id(), equalTo(moved.id()));
            ChildRead child = as(read.child(), ChildRead.class);
            assertThat(child.map(), equalTo(map.toAttribute()));
            assertThat(child.path(), equalTo(as(moved.child(), ChildRead.class).path()));
        }
    }

    public void testNoChildrenToReadAboveEnrich() {
        EnrichExec enrich = enrich(List.of(attributes, new Alias(Source.EMPTY, "n", note)));
        assertThat(PushChildReadsToLookup.readChildrenAboveEnrich(enrich), sameInstance(enrich));
    }

    private Alias child(String path) {
        return new Alias(Source.EMPTY, "$$attributes." + path, new ChildRead(Source.EMPTY, attributes, path, DataType.KEYWORD));
    }

    private EnrichExec enrich(List<NamedExpression> fields) {
        List<Attribute> output = List.of(id, below);
        LocalSourceExec child = new LocalSourceExec(Source.EMPTY, output, EmptyLocalSupplier.EMPTY);
        return new EnrichExec(Source.EMPTY, child, Enrich.Mode.ANY, "match", id, "policy", "id", Map.of("", "index"), fields);
    }

    private static <T> T as(Object node, Class<T> type) {
        assertThat(node, instanceOf(type));
        return type.cast(node);
    }
}
