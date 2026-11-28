/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedContainerField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.enrich.ResolvedEnrichPolicy;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.resolution;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} read a nested collection through the {@code _doc} of the rows, which only the data
 * nodes can do. When a {@code SORT}, a {@code LIMIT}, a merge of branches or a coordinator-only command comes between the rows
 * and the command, the collection travels as a container column the relations output, and the command reads that column. The
 * indices are the ones {@link AnalyzerNestedExpandTests} describes.
 */
public class AnalyzerNestedAcrossMergeTests extends AnalyzerTestCase {
    public AnalyzerNestedAcrossMergeTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testExpandAfterSortAndLimitReadsAContainer() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku");
        NestedExpand expand = onlyExpand(plan);
        assertThat(expand.container(), is(notNullValue()));
        assertThat(((NestedContainerField) ((FieldAttribute) expand.container()).field()).path(), equalTo("items"));
        assertThat(names(plan.output()), contains("id", "items.sku"));
        assertThat(containers(onlyRelation(plan)), hasSize(1));
    }

    public void testExpandAfterSortAndLimitOverSeveralIndices() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne, ne_other | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
        assertThat(containers(onlyRelation(plan)), hasSize(1));
    }

    public void testExpandAfterLimitReadsThroughAnAlias() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL o = items | LIMIT 5 | NESTED_EXPAND o | KEEP id, o.sku");
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
        assertThat(names(plan.output()), contains("id", "o.sku"));
    }

    public void testExpandAfterLimitReadsAnAliasThroughAKeepOfEverything() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | EVAL o = items | KEEP * | LIMIT 5 | NESTED_EXPAND o | KEEP id, o.sku");
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
        assertThat(names(plan.output()), contains("id", "o.sku"));
    }

    public void testAnyAfterSortAndLimitReadsAContainer() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | SORT id | LIMIT 5 | WHERE NESTED_ANY(items.qty > 1) | KEEP id");
        List<NestedPredicate> predicates = predicates(plan);
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().container(), is(notNullValue()));
        assertThat(containers(onlyRelation(plan)), hasSize(1));
        assertThat(names(plan.output()), contains("id"));
    }

    public void testAnyInEvalAfterLimitReadsAContainer() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LIMIT 5 | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit");
        assertThat(predicates(plan).getFirst().container(), is(notNullValue()));
        assertThat(names(plan.output()), contains("id", "hit"));
    }

    public void testAnyKeepsTheContainerOutOfTheOutput() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | LIMIT 5 | WHERE NESTED_ANY(items.qty > 1)");
        assertThat(names(plan.output()), contains("id"));
    }

    public void testExpandAfterForkAndLimitReadsAContainerFromEveryBranch() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku, _fork"
        );
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
        assertThat(relations(plan), hasSize(2));
        for (EsRelation relation : relations(plan)) {
            assertThat(containers(relation), hasSize(1));
        }
        assertThat(names(plan.output()), contains("id", "items.sku", "_fork"));
        assertEveryMergeCarriesTheContainer(plan);
    }

    public void testExpandAfterSubqueriesAndLimitReadsAContainerFromEveryBranch() {
        for (String source : List.of("(FROM ne), (FROM ne)", "ne, (FROM ne)", "(FROM ne | WHERE id == \"1\"), (FROM ne_other)")) {
            LogicalPlan plan = nestedAnalyzer().query("FROM " + source + " | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku");
            assertThat(source, onlyExpand(plan).container(), is(notNullValue()));
            assertThat(source, names(plan.output()), contains("id", "items.sku"));
            for (EsRelation relation : relations(plan)) {
                assertThat(source, containers(relation), hasSize(1));
            }
            assertEveryMergeCarriesTheContainer(plan);
        }
    }

    public void testAnyAfterForkAndLimitReadsAContainerFromEveryBranch() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | SORT id | LIMIT 5 | WHERE NESTED_ANY(items.qty > 1) | KEEP id, _fork"
        );
        assertThat(predicates(plan).getFirst().container(), is(notNullValue()));
        assertThat(plan.anyMatch(MergePlan.class::isInstance), is(true));
        assertThat(names(plan.output()), contains("id", "_fork"));
    }

    public void testAnyAfterSubqueriesAndLimitReadsAContainerFromEveryBranch() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM (FROM ne), (FROM ne) | SORT id | LIMIT 5 | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        assertThat(predicates(plan).getFirst().container(), is(notNullValue()));
        for (EsRelation relation : relations(plan)) {
            assertThat(containers(relation), hasSize(1));
        }
    }

    public void testExpandAfterAViewAndASubqueryAndLimit() {
        LogicalPlan plan = nestedAnalyzer().addView("v", "FROM ne | WHERE id == \"1\"")
            .query("FROM v, (FROM ne) | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
    }

    public void testExpandAfterACoordinatorEnrichReadsAContainer() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | ENRICH _coordinator:ne_label ON id WITH label | NESTED_EXPAND items | KEEP id, label, items.sku"
        );
        assertThat(onlyExpand(plan).container(), is(notNullValue()));
        assertThat(names(plan.output()), contains("id", "label", "items.sku"));
    }

    public void testExpandWithNothingBetweenTheRowsAndTheCommandKeepsReadingDocs() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE id == \"1\" | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(onlyExpand(plan).container(), is(nullValue()));
        assertThat(containers(onlyRelation(plan)), hasSize(0));
    }

    public void testAnyWithNothingBetweenTheRowsAndThePredicateKeepsReadingDocs() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | WHERE id == \"1\" | WHERE NESTED_ANY(items.qty > 1) | KEEP id");
        assertThat(predicates(plan).getFirst().container(), is(nullValue()));
        assertThat(containers(onlyRelation(plan)), hasSize(0));
    }

    public void testExpandDirectlyAfterAMergeStillMovesIntoTheBranches() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku, _fork"
        );
        List<NestedExpand> expands = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, expands::add);
        assertThat(expands, hasSize(2));
        assertThat(expands.stream().map(NestedExpand::container).toList(), everyItem(is(nullValue())));
    }

    public void testExpandNeedsEveryNodeToReadContainers() {
        withoutContainers().error(
            "FROM ne | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku",
            containsString("NESTED_EXPAND cannot follow [LIMIT 5]")
        );
    }

    public void testAnyNeedsEveryNodeToReadContainers() {
        withoutContainers().error(
            "FROM ne | LIMIT 5 | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            containsString("NESTED_ANY cannot follow [LIMIT 5]")
        );
    }

    public void testExpandCannotReadAChildWhoseTypeDiffersBetweenIndices() {
        nestedAnalyzer().error(
            "FROM ne_types | SORT id | LIMIT 5 | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x",
            containsString("NESTED_EXPAND cannot read [")
        );
    }

    public void testExpandCannotReadAChildWhoseTypeDiffersBetweenBranches() {
        nestedAnalyzer().error(
            "FROM (FROM ne), (FROM ne_text_qty) | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id",
            containsString("its type differs between branches")
        );
    }

    private TestAnalyzer nestedAnalyzer() {
        return withIndices(AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedContainerField.VERSION)));
    }

    /** Every node reads nested expansion and predicates, but not containers. */
    private static TestAnalyzer withoutContainers() {
        return withIndices(AnalyzerNestedExpandTests.nestedAnalyzer(NestedPredicate.VERSION));
    }

    private static TestAnalyzer withIndices(TestAnalyzer analyzer) {
        EsField id = new EsField("id", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        EsField label = new EsField("label", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        FieldCapabilitiesIndexResponse ne = sameNestedFields("ne");
        FieldCapabilitiesIndexResponse other = sameNestedFields("ne_other");
        FieldCapabilitiesIndexResponse textQty = index(
            "ne_text_qty",
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.qty", "keyword")
        );
        return analyzer.addIndex("ne_other", resolution("ne_other", other))
            .addIndex("ne_text_qty", resolution("ne_text_qty", textQty))
            .addIndex("ne,ne_other", resolution("ne,ne_other", ne, other))
            .addEnrichPolicy(
                Enrich.Mode.COORDINATOR,
                "ne_label",
                new ResolvedEnrichPolicy(
                    "id",
                    EnrichPolicy.MATCH_TYPE,
                    List.of("label"),
                    Map.of("", "ne_label"),
                    Map.of("id", id, "label", label)
                )
            );
    }

    private static void assertEveryMergeCarriesTheContainer(LogicalPlan plan) {
        List<MergePlan> merges = new ArrayList<>();
        plan.forEachDown(MergePlan.class, merges::add);
        assertThat(merges, hasSize(1));
        for (MergePlan merge : merges) {
            List<String> names = names(merge.output());
            assertThat(names.stream().filter(n -> n.startsWith(NestedContainerField.NAME_PREFIX)).toList(), hasSize(1));
            assertThat(names.stream().filter(n -> n.startsWith(NestedScopeField.PREFIX)).toList(), hasSize(0));
        }
    }

    private static NestedExpand onlyExpand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static List<NestedPredicate> predicates(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        return found;
    }

    private static List<EsRelation> relations(LogicalPlan plan) {
        List<EsRelation> found = new ArrayList<>();
        plan.forEachDown(EsRelation.class, found::add);
        return found;
    }

    private static FieldCapabilitiesIndexResponse sameNestedFields(String name) {
        return index(
            name,
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.qty", "long")
        );
    }

    private static EsRelation onlyRelation(LogicalPlan plan) {
        List<EsRelation> found = relations(plan);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static List<Attribute> containers(EsRelation relation) {
        return relation.output().stream().filter(a -> a instanceof FieldAttribute f && f.field() instanceof NestedContainerField).toList();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
