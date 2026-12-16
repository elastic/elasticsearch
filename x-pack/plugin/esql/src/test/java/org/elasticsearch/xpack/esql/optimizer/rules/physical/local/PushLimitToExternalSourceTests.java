/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.instanceOf;

public class PushLimitToExternalSourceTests extends ESTestCase {

    public void testLimitPushedToExternalSource() {
        ExternalSourceExec ext = externalSource();
        assertEquals(FormatReader.NO_LIMIT, ext.pushedLimit());

        LimitExec limitExec = new LimitExec(Source.EMPTY, ext, literal(10), null);
        PhysicalPlan result = applyRule(limitExec);

        assertThat(result, instanceOf(LimitExec.class));
        LimitExec resultLimit = (LimitExec) result;
        assertThat(resultLimit.child(), instanceOf(ExternalSourceExec.class));
        ExternalSourceExec resultExt = (ExternalSourceExec) resultLimit.child();
        assertEquals(10, resultExt.pushedLimit());
    }

    /**
     * A scan that expands a list still takes the limit, and keeps the list: every file row gives at least one row, so
     * stopping after that many file rows cannot return too few.
     */
    public void testLimitPushedToAScanThatExpandsAList() {
        List<Attribute> attrs = List.of(
            new ReferenceAttribute(Source.EMPTY, "x", DataType.INTEGER),
            new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG)
        );
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true)))
        );
        ExternalSourceExec ext = new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", attrs, Map.of(), Map.of(), null)
            .withExpandedList(items);

        LimitExec result = (LimitExec) applyRule(new LimitExec(Source.EMPTY, ext, literal(10), null));

        ExternalSourceExec resultExt = (ExternalSourceExec) result.child();
        assertEquals(10, resultExt.pushedLimit());
        assertEquals(items, resultExt.expandedList());
    }

    /**
     * Pins what the rule list relies on, which is the same with or without a list. A filter on a field of an expanded list
     * stays above the scan, and can drop any number of the rows the scan gives. The
     * limit must then stay above the filter: pushed into the scan it would stop the read after that many file rows, before
     * the filter has found that many matches.
     */
    public void testLimitNotPushedPastAFilterAboveAScanThatExpandsAList() {
        ReferenceAttribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        List<Attribute> attrs = List.of(new ReferenceAttribute(Source.EMPTY, "x", DataType.INTEGER), qty);
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.LONG, true)))
        );
        ExternalSourceExec ext = new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", attrs, Map.of(), Map.of(), null)
            .withExpandedList(items);
        FilterExec filter = new FilterExec(Source.EMPTY, ext, new IsNotNull(Source.EMPTY, qty));
        LimitExec limit = new LimitExec(Source.EMPTY, filter, literal(10), null);

        assertSame(limit, applyRule(limit));
        assertEquals(FormatReader.NO_LIMIT, ext.pushedLimit());
    }

    /**
     * The limit above a dataset's expansion counts element rows and stays; the copy the logical optimizer puts below it
     * counts file rows and reaches the scan.
     */
    public void testOnlyTheLimitBelowADatasetExpansionReachesTheScan() {
        ExternalSourceExec ext = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            List.of(new ReferenceAttribute(Source.EMPTY, "x", DataType.INTEGER), DatasetExpansionFixtures.itemsColumn()),
            Map.of(),
            Map.of(),
            null
        );
        LimitExec above = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(ext), literal(10), null);
        assertSame(above, applyRule(above));

        LimitExec copy = new LimitExec(Source.EMPTY, ext, literal(10), null);
        LimitExec top = new LimitExec(Source.EMPTY, DatasetExpansionFixtures.expandItems(copy), literal(10), null);
        DatasetNestedExpandExec expand = as(as(applyRule(top), LimitExec.class).child(), DatasetNestedExpandExec.class);
        assertEquals(10, as(as(expand.child(), LimitExec.class).child(), ExternalSourceExec.class).pushedLimit());
    }

    public void testLimitNotPushedToNonExternalSource() {
        ExternalSourceExec ext = externalSource();
        LimitExec innerLimit = new LimitExec(Source.EMPTY, ext, literal(100), null);
        LimitExec outerLimit = new LimitExec(Source.EMPTY, innerLimit, literal(10), null);

        PhysicalPlan result = applyRule(outerLimit);

        // The rule only looks at direct child; inner LimitExec is not ExternalSourceExec
        assertThat(result, instanceOf(LimitExec.class));
        LimitExec resultLimit = (LimitExec) result;
        assertThat(resultLimit.child(), instanceOf(LimitExec.class));
    }

    public void testNoLimitDefault() {
        ExternalSourceExec ext = externalSource();
        assertEquals(FormatReader.NO_LIMIT, ext.pushedLimit());
    }

    public void testWithPushedLimitReturnsNewInstance() {
        ExternalSourceExec ext = externalSource();
        ExternalSourceExec withLimit = ext.withPushedLimit(42);

        assertNotSame(ext, withLimit);
        assertEquals(FormatReader.NO_LIMIT, ext.pushedLimit());
        assertEquals(42, withLimit.pushedLimit());
        assertEquals(ext.sourcePath(), withLimit.sourcePath());
        assertEquals(ext.sourceType(), withLimit.sourceType());
        assertEquals(ext.output(), withLimit.output());
    }

    public void testEqualsIncludesLimit() {
        ExternalSourceExec base = externalSource();
        ExternalSourceExec ext1 = base.withPushedLimit(10);
        ExternalSourceExec ext2 = base.withPushedLimit(10);
        ExternalSourceExec ext3 = base.withPushedLimit(20);

        assertEquals(ext1, ext2);
        assertNotEquals(ext1, ext3);
        assertEquals(ext1.hashCode(), ext2.hashCode());
    }

    private static ExternalSourceExec externalSource() {
        List<Attribute> attrs = List.of(new ReferenceAttribute(Source.EMPTY, "x", DataType.INTEGER));
        return new ExternalSourceExec(Source.EMPTY, "file:///test.csv", "file", attrs, Map.of(), Map.of(), null);
    }

    private static Literal literal(int value) {
        return new Literal(Source.EMPTY, value, DataType.INTEGER);
    }

    private static PhysicalPlan applyRule(LimitExec limitExec) {
        PushLimitToExternalSource rule = new PushLimitToExternalSource();
        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            null,
            FoldContext.small(),
            null
        );
        return rule.apply(limitExec, ctx);
    }
}
