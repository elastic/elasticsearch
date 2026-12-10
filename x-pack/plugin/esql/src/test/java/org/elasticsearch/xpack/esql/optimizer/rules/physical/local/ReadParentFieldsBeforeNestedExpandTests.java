/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class ReadParentFieldsBeforeNestedExpandTests extends ESTestCase {

    public void testRuntimeFieldIsReadBeforeTheExpansion() {
        Attribute calc = field("items.calc", DataType.LONG);
        PhysicalPlan plan = extract(expansion(), calc);

        NestedExpandExec rewritten = (NestedExpandExec) apply(plan, "items.calc");

        FieldExtractExec readParent = (FieldExtractExec) rewritten.child();
        assertThat(readParent.attributesToExtract(), contains(calc));
        assertThat(readParent.child(), instanceOf(LocalSourceExec.class));
    }

    /** A runtime field the data node reads above a {@code SORT ... LIMIT} is also read once per parent, before the expansion. */
    public void testRuntimeFieldReadAboveATopNIsReadBeforeTheExpansion() {
        Attribute calc = field("items.calc", DataType.LONG);
        PhysicalPlan plan = extract(topN(expansion()), calc);

        TopNExec rewritten = (TopNExec) apply(plan, "items.calc");

        FieldExtractExec readParent = (FieldExtractExec) ((NestedExpandExec) rewritten.child()).child();
        assertThat(readParent.attributesToExtract(), contains(calc));
    }

    public void testRuntimeFieldReadAboveAFilterIsReadBeforeTheExpansion() {
        Attribute calc = field("items.calc", DataType.LONG);
        PhysicalPlan plan = extract(filter(expansion()), calc);

        FilterExec rewritten = (FilterExec) apply(plan, "items.calc");

        FieldExtractExec readParent = (FieldExtractExec) ((NestedExpandExec) rewritten.child()).child();
        assertThat(readParent.attributesToExtract(), contains(calc));
    }

    public void testOrdinaryParentFieldStaysWhereItIsRead() {
        PhysicalPlan plan = extract(expansion(), field("note", DataType.KEYWORD));

        assertThat(apply(plan), sameInstance(plan));
    }

    /** Only a runtime field named under the expanded nested path is moved. */
    public void testRuntimeFieldOutsideTheNestedPathStaysWhereItIsRead() {
        PhysicalPlan plan = extract(topN(expansion()), field("calc", DataType.LONG));

        assertThat(apply(plan, "calc"), sameInstance(plan));
    }

    public void testRuntimeFieldWhoseNameOnlyStartsLikeTheNestedPathStaysWhereItIsRead() {
        PhysicalPlan plan = extract(topN(expansion()), field("items_total", DataType.LONG));

        assertThat(apply(plan, "items_total"), sameInstance(plan));
    }

    /** Late materialization reads an ordinary column after a {@code SORT ... LIMIT}, for the rows that survive it. */
    public void testOrdinaryParentFieldReadAboveATopNStaysThere() {
        PhysicalPlan plan = extract(topN(expansion()), field("note", DataType.KEYWORD));

        assertThat(apply(plan), sameInstance(plan));
    }

    /** An ordinary column read after a filter on the children is read only for the rows that pass it. */
    public void testOrdinaryParentFieldReadAboveAFilterStaysThere() {
        PhysicalPlan plan = extract(filter(expansion()), field("note", DataType.KEYWORD));

        assertThat(apply(plan), sameInstance(plan));
    }

    public void testOnlyTheRuntimeFieldsOfAReadMoveBeforeTheExpansion() {
        Attribute calc = field("items.calc", DataType.LONG);
        Attribute note = field("note", DataType.KEYWORD);
        PhysicalPlan plan = new FieldExtractExec(
            Source.EMPTY,
            topN(expansion()),
            List.of(calc, note),
            MappedFieldType.FieldExtractPreference.NONE
        );

        FieldExtractExec rewritten = (FieldExtractExec) apply(plan, "items.calc");

        assertThat(rewritten.attributesToExtract(), contains(note));
        FieldExtractExec readParent = (FieldExtractExec) ((NestedExpandExec) ((TopNExec) rewritten.child()).child()).child();
        assertThat(readParent.attributesToExtract(), contains(calc));
    }

    private static PhysicalPlan apply(PhysicalPlan plan, String... runtimeFields) {
        Set<String> runtime = Set.of(runtimeFields);
        SearchStats stats = new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean isRuntimeField(FieldAttribute.FieldName field) {
                return runtime.contains(field.string());
            }
        };
        LocalPhysicalOptimizerContext context = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            stats
        );
        return new ReadParentFieldsBeforeNestedExpand().apply(plan, context);
    }

    private static NestedExpandExec expansion() {
        Attribute doc = new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(doc), null);
        return new NestedExpandExec(Source.EMPTY, source, "items", List.of(field("items.qty", DataType.LONG)), List.of("qty"), null);
    }

    private static TopNExec topN(NestedExpandExec expand) {
        Order order = new Order(Source.EMPTY, expand.expanded().getFirst(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        return new TopNExec(Source.EMPTY, expand, List.of(order), new Literal(Source.EMPTY, 1, DataType.INTEGER), null);
    }

    private static FilterExec filter(NestedExpandExec expand) {
        Literal hundred = new Literal(Source.EMPTY, 100L, DataType.LONG);
        return new FilterExec(Source.EMPTY, expand, new GreaterThan(Source.EMPTY, expand.expanded().getFirst(), hundred));
    }

    private static FieldExtractExec extract(PhysicalPlan child, Attribute attribute) {
        return new FieldExtractExec(Source.EMPTY, child, List.of(attribute), MappedFieldType.FieldExtractPreference.NONE);
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }
}
