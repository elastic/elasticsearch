/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class ReadParentFieldsBeforeNestedExpandTests extends ESTestCase {

    public void testParentColumnIsReadBeforeTheExpansion() {
        Attribute calc = field("items.calc", DataType.LONG);
        NestedExpandExec expand = expansion();
        PhysicalPlan plan = extract(expand, calc);

        PhysicalPlan rewritten = new ReadParentFieldsBeforeNestedExpand().apply(plan);

        NestedExpandExec rewrittenExpand = (NestedExpandExec) rewritten;
        FieldExtractExec readParent = (FieldExtractExec) rewrittenExpand.child();
        assertThat(readParent.attributesToExtract(), contains(calc));
        assertThat(readParent.child(), instanceOf(LocalSourceExec.class));
    }

    /**
     * Late materialization reads the kept columns after a {@code SORT ... LIMIT} for the rows that survive it. Reading them before the
     * expansion instead would read every parent the expansion sees.
     */
    public void testParentColumnReadAboveATopNStaysThere() {
        Attribute calc = field("items.calc", DataType.LONG);
        NestedExpandExec expand = expansion();
        Order order = new Order(Source.EMPTY, expand.expanded().getFirst(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        TopNExec topN = new TopNExec(Source.EMPTY, expand, List.of(order), new Literal(Source.EMPTY, 1, DataType.INTEGER), null);
        PhysicalPlan plan = extract(topN, calc);

        assertThat(new ReadParentFieldsBeforeNestedExpand().apply(plan), sameInstance(plan));
    }

    private static NestedExpandExec expansion() {
        Attribute doc = new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(doc), null);
        return new NestedExpandExec(Source.EMPTY, source, "items", List.of(field("items.qty", DataType.LONG)), List.of("qty"), null);
    }

    private static FieldExtractExec extract(PhysicalPlan child, Attribute attribute) {
        return new FieldExtractExec(Source.EMPTY, child, List.of(attribute), MappedFieldType.FieldExtractPreference.NONE);
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
