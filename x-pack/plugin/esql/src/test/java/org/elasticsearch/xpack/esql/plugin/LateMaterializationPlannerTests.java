/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.junit.Before;

import java.util.List;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * Node-level late materialization over {@code NESTED_EXPAND}, on the indices of {@link AnalyzerNestedExpandTests}. Their
 * {@code ne_rt} defines {@code items.calc} as a runtime field, which the golden tests' mappings cannot express.
 */
public class LateMaterializationPlannerTests extends ESTestCase {

    private static final String DEFAULT_LIMIT_WARNING = "No limit defined, adding default limit of [1000]";

    @Before
    public void requireNestedExpand() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    /**
     * The node reduction reads the columns it defers by {@code _doc}, once per row that survives the cut, so a runtime field of
     * the parent would run its script once per child row. The data node reads it instead, once per parent, and the reduction
     * still defers the ordinary {@code id}.
     */
    public void testTopNReadsTheRuntimeFieldOfTheParentOnTheDataNode() {
        assertRuntimeFieldReadOnTheDataNode(
            "FROM ne_rt | NESTED_EXPAND items | SORT items.sku | LIMIT 10 | KEEP id, items.sku, items.calc"
        );
    }

    public void testTopNByReadsTheRuntimeFieldOfTheParentOnTheDataNode() {
        assertRuntimeFieldReadOnTheDataNode(
            "FROM ne_rt | NESTED_EXPAND items | SORT items.sku | LIMIT 1 BY items.sku | KEEP id, items.sku, items.calc"
        );
        assertWarnings(DEFAULT_LIMIT_WARNING);
    }

    public void testLimitByReadsTheRuntimeFieldOfTheParentOnTheDataNode() {
        assertRuntimeFieldReadOnTheDataNode("FROM ne_rt | NESTED_EXPAND items | LIMIT 1 BY items.sku | KEEP id, items.sku, items.calc");
        assertWarnings(DEFAULT_LIMIT_WARNING);
    }

    /** Without {@code NESTED_EXPAND} each row has its own document, so the node reduction defers a runtime field too. */
    public void testRuntimeFieldWithoutNestedExpandIsDeferred() {
        ReductionPlan reduction = reduce("FROM ne_rt | SORT id | LIMIT 10 | KEEP id, items.calc", "items.calc"::equals);
        assertThat(names(reduction.dataNodePlan().output()), not(hasItem("items.calc")));
        assertThat(extracted(reduction), equalTo(List.of("items.calc")));
    }

    /** The shards of this node decide: where none of them defines the name as a runtime field, the node reduction defers it. */
    public void testFieldNoShardHereReadsAsARuntimeFieldIsDeferred() {
        ReductionPlan reduction = reduce(
            "FROM ne_rt | NESTED_EXPAND items | SORT items.sku | LIMIT 10 | KEEP id, items.sku, items.calc",
            name -> false
        );
        assertThat(names(reduction.dataNodePlan().output()), not(hasItem("items.calc")));
        assertThat(extracted(reduction), containsInAnyOrder("id", "items.calc"));
    }

    /**
     * Only a runtime field named under the nested path is read before the expansion, see {@code ReadParentFieldsBeforeNestedExpand},
     * so the node reduction defers one named elsewhere.
     */
    public void testRuntimeFieldOutsideTheNestedPathIsDeferred() {
        ReductionPlan reduction = reduce(
            "FROM ne_rt | NESTED_EXPAND items | SORT items.sku | LIMIT 10 | KEEP id, items.sku, items.calc",
            name -> name.equals("id") || name.equals("items.calc")
        );
        assertThat(names(reduction.dataNodePlan().output()), not(hasItem("id")));
        assertThat(extracted(reduction), equalTo(List.of("id")));
    }

    private static void assertRuntimeFieldReadOnTheDataNode(String query) {
        ReductionPlan reduction = reduce(query, "items.calc"::equals);
        assertThat(names(reduction.dataNodePlan().output()), hasItem("items.calc"));
        assertThat(names(reduction.dataNodePlan().output()), not(hasItem("id")));
        assertThat(extracted(reduction), equalTo(List.of("id")));
    }

    /**
     * @param isRuntimeField whether a shard of the data node defines the field of that name as a runtime field
     */
    private static ReductionPlan reduce(String query, Predicate<String> isRuntimeField) {
        Configuration configuration = configuration(new QueryPragmas(Settings.EMPTY));
        TestPlannerOptimizer optimizer = new TestPlannerOptimizer(
            configuration,
            AnalyzerNestedExpandTests.nestedAnalyzer(TransportVersion.current()).buildAnalyzer(),
            EsqlFlags.withFetchPhase(EsqlFlags.FetchPhaseMode.DISABLED)
        );
        var dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(optimizer.distributedPlan(query), configuration).v2();
        assertThat(dataNodePlan, instanceOf(ExchangeSinkExec.class));
        ReductionPlan reduction = ComputeService.reductionPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            configuration,
            configuration.newFoldContext(),
            (ExchangeSinkExec) dataNodePlan,
            isRuntimeField,
            true,
            true,
            null
        );
        assertThat("late materialization plans the query", reduction.isPassThrough(), equalTo(false));
        return reduction;
    }

    /** The columns the node reduction reads by {@code _doc}. */
    private static List<String> extracted(ReductionPlan reduction) {
        return reduction.nodeReducePlan()
            .collect(FieldExtractExec.class)
            .stream()
            .flatMap(extract -> extract.attributesToExtract().stream())
            .map(Attribute::name)
            .toList();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
