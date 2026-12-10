/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.is;

/**
 * {@link ReceivedExternalPlans#readsExternalData} is what a receiving node decides its refusals by, so it has to find an external node
 * wherever a plan can carry one: a bare exec, a relation deep inside a fragment, any branch of a merged plan.
 */
public class ReceivedExternalPlansTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    public void testNoExternalNode() {
        assertThat(ReceivedExternalPlans.readsExternalData(sink(new LocalSourceExec(SRC, output(), EmptyLocalSupplier.EMPTY))), is(false));
    }

    public void testNullPlan() {
        assertThat(ReceivedExternalPlans.readsExternalData(null), is(false));
    }

    public void testBareExec() {
        assertThat(ReceivedExternalPlans.readsExternalData(sink(exec("logs"))), is(true));
        assertThat(ReceivedExternalPlans.readsExternalData(sink(exec(null))), is(true));
    }

    public void testRelationNestedInsideFragment() {
        LogicalPlan fragment = new Limit(
            SRC,
            new Literal(SRC, 10, DataType.INTEGER),
            new Filter(SRC, relation("deep"), new Literal(SRC, true, DataType.BOOLEAN))
        );
        PhysicalPlan plan = sink(new LimitExec(SRC, new FragmentExec(fragment), new Literal(SRC, 10, DataType.INTEGER), null));
        assertThat(ReceivedExternalPlans.readsExternalData(plan), is(true));
        assertThat(ReceivedExternalPlans.readsExternalData(sink(new FragmentExec(relation(null)))), is(true));
    }

    public void testAnyBranchOfAMergedPlan() {
        PhysicalPlan merged = new MergeExec(
            SRC,
            List.of(new LocalSourceExec(SRC, output(), EmptyLocalSupplier.EMPTY), new FragmentExec(relation("right"))),
            output(),
            MergeExec.Kind.UNION
        );
        assertThat(ReceivedExternalPlans.readsExternalData(sink(merged)), is(true));
    }

    private static PhysicalPlan sink(PhysicalPlan child) {
        return new ExchangeSinkExec(SRC, output(), false, child);
    }

    private static List<Attribute> output() {
        return List.of(new FieldAttribute(SRC, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)));
    }

    private static ExternalSourceExec exec(String datasetName) {
        return new ExternalSourceExec(SRC, "s3://bucket/data/*.parquet", "parquet", output(), Map.of(), Map.of(), null, 10).withDatasetName(
            datasetName
        );
    }

    private static ExternalRelation relation(String datasetName) {
        List<Attribute> output = output();
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            SchemaAttributeBridge.attributes(AsyncExternalSourceOperatorFactory.readFields(output)),
            "parquet",
            "s3://bucket/data/*.parquet"
        );
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, FileList.UNRESOLVED, Map.of(), datasetName);
    }
}
