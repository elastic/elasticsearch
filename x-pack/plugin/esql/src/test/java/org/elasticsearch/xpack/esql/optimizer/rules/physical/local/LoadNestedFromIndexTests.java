/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * What the nested-read rule keeps through the plan below a {@code NESTED_EXPAND}: the index's {@code _doc}, carried
 * through every projection, evaluation and lookup join between the scan and the expansion.
 */
public class LoadNestedFromIndexTests extends ESTestCase {

    private static final Attribute DOC = new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
    private static final Attribute ID = new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG);
    private static final Attribute SKU = new ReferenceAttribute(Source.EMPTY, null, "items.sku", DataType.KEYWORD);

    /** A projection below the expansion that drops {@code _doc} keeps it. */
    public void testIndexProjectionKeepsDoc() {
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, index(), List.of(ID)));
        ProjectExec project = as(as(apply(plan), NestedExpandExec.class).child(), ProjectExec.class);
        assertThat(project.output(), equalTo(List.of(ID, DOC)));
    }

    /** A projection whose own column is named {@code _doc} keeps the index's under a name of its own. */
    public void testIndexDocUnderAnotherNameBesideAColumnNamedDoc() {
        Alias named = new Alias(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), new Literal(Source.EMPTY, 1L, DataType.LONG));
        PhysicalPlan eval = new EvalExec(Source.EMPTY, index(), List.of(named));
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, eval, List.of(ID, named.toAttribute())));
        ProjectExec project = as(as(apply(plan), NestedExpandExec.class).child(), ProjectExec.class);
        List<? extends NamedExpression> projections = project.projections();
        assertThat(projections.size(), equalTo(3));
        Alias carried = as(projections.get(2), Alias.class);
        assertThat(carried.name(), equalTo("$$nested_expand$_doc"));
        // The evaluation's column replaced _doc by name, so it was carried below it under the same name
        assertThat(as(carried.child(), Attribute.class).name(), equalTo("$$nested_expand$_doc"));
        assertTrue(EsQueryExec.isDocAttribute(as(carried.child(), Attribute.class)));
    }

    /** A lookup join below the expansion keeps {@code _doc} through its left side. */
    public void testIndexDocThroughALookupJoin() {
        PhysicalPlan left = new ProjectExec(Source.EMPTY, index(), List.of(ID));
        LocalSourceExec lookup = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan join = new LookupJoinExec(Source.EMPTY, left, lookup, List.of(ID), List.of(ID), List.of(), null);
        LookupJoinExec kept = as(as(apply(expand(join)), NestedExpandExec.class).child(), LookupJoinExec.class);
        assertThat(kept.output(), hasItem(DOC));
        assertThat(kept.left().output(), equalTo(List.of(ID, DOC)));
    }

    /** A plan whose scan has no {@code _doc} to keep is left as it is. */
    public void testNoDocLeavesThePlan() {
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, source, List.of(ID)));
        assertThat(apply(plan), equalTo(plan));
        assertThat(as(plan, NestedExpandExec.class).child().output(), not(hasItem(DOC)));
    }

    private static LocalSourceExec index() {
        return new LocalSourceExec(Source.EMPTY, List.of(ID, DOC), EmptyLocalSupplier.EMPTY);
    }

    private static NestedExpandExec expand(PhysicalPlan child) {
        return new NestedExpandExec(Source.EMPTY, child, "items", List.of(SKU), List.of("sku"));
    }

    private static PhysicalPlan apply(PhysicalPlan plan) {
        return new LoadNestedFromIndex().apply(plan);
    }
}
