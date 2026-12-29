/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The rule keeps the parent {@code _doc} on the page for a predicate that reads child documents. Only an index has those, so
 * it asks for {@link NestedPredicate} rather than for either form; these pin that the argument is what keeps the dataset
 * form out, since a dataset predicate is refused at analysis and never reaches a plan of its own accord.
 */
public class LoadNestedFromIndexTests extends ESTestCase {
    private static final FieldAttribute SKU = new FieldAttribute(
        Source.EMPTY,
        "items.sku",
        new EsField("items.sku", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
    );

    private static final FieldAttribute DOC = new FieldAttribute(
        Source.EMPTY,
        EsQueryExec.DOC_ID_FIELD.getName(),
        EsQueryExec.DOC_ID_FIELD
    );

    public void testKeepsTheDocForAnIndexPredicate() {
        PhysicalPlan plan = filterOn(indexPredicate());
        PhysicalPlan optimized = new LoadNestedFromIndex().apply(plan);
        assertThat(optimized, not(sameInstance(plan)));
        assertTrue(hasDoc(((FilterExec) unwrapProject(optimized)).child()));
    }

    public void testLeavesADatasetPredicateAlone() {
        PhysicalPlan plan = filterOn(datasetPredicate());
        assertThat(new LoadNestedFromIndex().apply(plan), sameInstance(plan));
    }

    /** The two plans differ only in the form of the predicate, so the rule's own argument is what tells them apart. */
    public void testTheTwoPlansAreOtherwiseTheSame() {
        assertThat(filterOn(indexPredicate()).child(), equalTo(filterOn(datasetPredicate()).child()));
    }

    private static NestedPredicate indexPredicate() {
        return new NestedPredicate(Source.EMPTY, "items", Literal.TRUE, List.of(SKU), List.of("sku"), null, EsqlTestUtils.TEST_CFG);
    }

    private static DatasetNestedPredicate datasetPredicate() {
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true)))
        );
        Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
        return new DatasetNestedPredicate(Source.EMPTY, "items", Literal.TRUE, List.of(sku), List.of("sku"), items, EsqlTestUtils.TEST_CFG);
    }

    /** A scan that reads {@code _doc}, a projection that drops it, and a filter above that holds the predicate. */
    private static FilterExec filterOn(Expression predicate) {
        EsQueryExec scan = new EsQueryExec(
            Source.EMPTY,
            "ne",
            IndexMode.STANDARD,
            List.<Attribute>of(DOC, SKU),
            null,
            null,
            null,
            List.of()
        );
        ProjectExec project = new ProjectExec(Source.EMPTY, scan, List.of((NamedExpression) SKU));
        return new FilterExec(Source.EMPTY, project, predicate);
    }

    private static PhysicalPlan unwrapProject(PhysicalPlan plan) {
        return plan instanceof ProjectExec project ? project.child() : plan;
    }

    private static boolean hasDoc(PhysicalPlan plan) {
        return plan.output().stream().anyMatch(EsQueryExec::isDocAttribute);
    }
}
