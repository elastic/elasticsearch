/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestCase;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mergedResolution;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * Tests demand-driven flattened-key resolution in {@link ResolveFlattenedKeys} across joins,
 * projections, shadowing, unmapped-field modes, and nested scopes.
 */
public class ResolveFlattenedKeysTests extends AnalyzerTestCase {

    public ResolveFlattenedKeysTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testOuterFlattenedKeyDoesNotLeakIntoSubqueryJoinRight() {
        assumeTrue("subquery join required", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | LEFT OUTER JOIN (FROM flat | WHERE id == "1") ON id
            | KEEP id, attributes.host
            """);
        assertConsistent(plan);

        SubqueryJoin join = findFirst(plan, SubqueryJoin.class);
        EsRelation left = findFirst(join.left(), EsRelation.class);
        EsRelation right = findFirst(join.right(), EsRelation.class);
        assertThat(Expressions.names(left.output()), hasItem("attributes.host"));
        assertThat(Expressions.names(right.output()), not(hasItem("attributes.host")));
    }

    public void testSubqueryFlattenedKeyDoesNotLeakIntoLeft() {
        assumeTrue("subquery join required", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | LEFT OUTER JOIN (FROM flat | KEEP id, attributes.env) ON id
            | KEEP id, attributes.env
            """);
        assertConsistent(plan);

        SubqueryJoin join = findFirst(plan, SubqueryJoin.class);
        EsRelation left = findFirst(join.left(), EsRelation.class);
        EsRelation right = findFirst(join.right(), EsRelation.class);
        assertThat(Expressions.names(left.output()), not(hasItem("attributes.env")));
        assertThat(Expressions.names(right.output()), hasItem("attributes.env"));
    }

    public void testOuterRefCannotPullFlattenedKeyFromSubqueryJoinRight() {
        assumeTrue("subquery join required", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        flattenedAnalyzer().error("""
            FROM plain
            | LEFT OUTER JOIN (FROM flat | KEEP id) ON id
            | KEEP id, attributes.host
            """, containsString("Unknown column [attributes.host]"));
    }

    public void testOuterRefCannotPullUnreferencedFlattenedKeyFromSubqueryJoinRightWithoutKeep() {
        assumeTrue("subquery join required", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        flattenedAnalyzer().error("""
            FROM plain
            | LEFT OUTER JOIN (FROM flat) ON id
            | KEEP id, attributes.host
            """, containsString("Unknown column [attributes.host]"));
    }

    public void testFlattenedKeyAsJoinKeyOnBothSides() {
        assumeTrue("subquery join required", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | LEFT OUTER JOIN (FROM flat | KEEP attributes.host) ON attributes.host
            | KEEP id, attributes.host
            """);
        assertConsistent(plan);

        SubqueryJoin join = findFirst(plan, SubqueryJoin.class);
        EsRelation left = findFirst(join.left(), EsRelation.class);
        EsRelation right = findFirst(join.right(), EsRelation.class);
        assertThat(Expressions.names(left.output()), hasItem("attributes.host"));
        assertThat(Expressions.names(right.output()), hasItem("attributes.host"));
    }

    public void testFlattenedKeyInWhereInSubqueryIsolatedPerSide() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | WHERE attributes.host IN (FROM flat | KEEP attributes.env)
            | KEEP id
            """);
        assertConsistent(plan);

        AbstractInSubqueryJoin join = findFirst(plan, AbstractInSubqueryJoin.class);
        EsRelation left = findFirst(join.left(), EsRelation.class);
        EsRelation right = findFirst(join.right(), EsRelation.class);
        assertThat(Expressions.names(left.output()), hasItem("attributes.host"));
        assertThat(Expressions.names(left.output()), not(hasItem("attributes.env")));
        assertThat(Expressions.names(right.output()), hasItem("attributes.env"));
        assertThat(Expressions.names(right.output()), not(hasItem("attributes.host")));
    }

    public void testKeepBlocksUnkeptFlattenedKey() {
        flattenedAnalyzer().error("""
            FROM flat
            | KEEP id
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));
    }

    public void testKeepWildcardAdmitsMatchingFlattenedKey() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | KEEP id, attributes.*
            | WHERE attributes.host == "a"
            | KEEP id, attributes.host
            """);
        assertConsistent(plan);
        assertThat(Expressions.names(plan.output()), contains("id", "attributes.host"));
    }

    public void testDropBlocksDroppedFlattenedKey() {
        flattenedAnalyzer().error("""
            FROM flat
            | DROP attributes.host
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));
    }

    public void testDropWildcardBlocksMatchingFlattenedKey() {
        flattenedAnalyzer().error("""
            FROM flat
            | DROP attributes*
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));

        flattenedAnalyzer().statementError("""
            SET unmapped_fields="nullify";
            FROM flat
            | DROP attributes.*
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));

        flattenedAnalyzer().error("""
            FROM flat
            | DROP attributes.*
            | WHERE attributes.host == "a"
            """, containsString("No matches found for pattern [attributes.*]"));
    }

    public void testDropUnrelatedColumnStillAllowsFlattenedKey() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | DROP id
            | WHERE attributes.host == "a"
            | KEEP attributes.host
            """);
        assertConsistent(plan);
        assertThat(Expressions.names(plan.output()), contains("attributes.host"));
    }

    public void testRenameFlattenedKeyBlocksOldName() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | RENAME attributes.host AS host
            | WHERE host == "a"
            | KEEP id, host
            """);
        assertConsistent(plan);
        assertThat(Expressions.names(plan.output()), contains("id", "host"));

        flattenedAnalyzer().error("""
            FROM flat
            | RENAME attributes.host AS host
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));
    }

    public void testChainedRenameDoesNotInjectOverwrittenFlattenedKey() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | RENAME id AS attributes.host, attributes.host AS renamed
            | KEEP renamed
            """);
        assertConsistent(plan);
        EsRelation esr = findFirst(plan, EsRelation.class);
        assertThat(Expressions.names(esr.output()), not(hasItem("attributes.host")));
    }

    public void testEvalAliasShadowsFlattenedKey() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | EVAL attributes.host = "custom"
            | WHERE attributes.host == "custom"
            | KEEP attributes.host
            """);
        assertConsistent(plan);
        EsRelation esr = findFirst(plan, EsRelation.class);
        assertThat(Expressions.names(esr.output()), not(hasItem("attributes.host")));
    }

    public void testStatsBoundaryAndGroupingAliasShadowing() {
        flattenedAnalyzer().error("""
            FROM flat
            | STATS c = COUNT(*) BY id
            | WHERE attributes.host == "a"
            """, containsString("Unknown column [attributes.host]"));

        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | STATS c = COUNT(attributes.host) BY attributes.host = id
            """);
        assertConsistent(plan);
        EsRelation esr = findFirst(plan, EsRelation.class);
        assertThat(Expressions.names(esr.output()), not(hasItem("attributes.host")));
    }

    public void testInlineStatsPreservesFlattenedKeyThroughMainInput() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | INLINE STATS c = COUNT(*) BY id
            | WHERE attributes.host == "a"
            | KEEP id, c, attributes.host
            """);
        assertConsistent(plan);
        EsRelation esr = findFirst(plan, EsRelation.class);
        assertThat(Expressions.names(esr.output()), hasItem("attributes.host"));
    }

    public void testLookupJoinNeverInjectsFlattenedKeysFromLookupIndex() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM flat
            | LOOKUP JOIN flat_lookup ON id
            | KEEP id, attributes.host
            """);
        assertConsistent(plan);
        List<EsRelation> relations = findAll(plan, EsRelation.class);
        for (EsRelation esr : relations) {
            if (esr.indexMode() == IndexMode.LOOKUP) {
                assertThat(Expressions.names(esr.output()), not(hasItem("attributes.host")));
            } else {
                assertThat(Expressions.names(esr.output()), hasItem("attributes.host"));
            }
        }
    }

    public void testFlattenedKeyWinsOverUnmappedNullifyAndLoad() {
        assertFlattenedKeyWinsOverUnmapped("""
            SET unmapped_fields="nullify";
            FROM flat
            | KEEP id, attributes.host
            """);
        assertFlattenedKeyWinsOverUnmapped("""
            SET unmapped_fields="load";
            FROM flat
            | KEEP id, attributes.host
            """);
    }

    private void assertFlattenedKeyWinsOverUnmapped(String query) {
        LogicalPlan plan = flattenedAnalyzer().statement(query);
        assertConsistent(plan);
        Attribute host = plan.output().stream().filter(a -> a.name().equals("attributes.host")).findFirst().orElseThrow();
        assertThat(host.dataType(), equalTo(DataType.KEYWORD));
        EsRelation esr = findFirst(plan, EsRelation.class);
        FieldAttribute esrHost = (FieldAttribute) esr.output()
            .stream()
            .filter(a -> a.name().equals("attributes.host"))
            .findFirst()
            .orElseThrow();
        assertThat(esrHost.field(), instanceOf(EsField.class));
        assertThat(esrHost.field(), not(instanceOf(PotentiallyUnmappedKeywordEsField.class)));
    }

    public void testPartiallyMappedFlattenedParentProducesPotentiallyUnmappedFieldUnderLoad() {
        LogicalPlan plan = flattenedAnalyzer().statement("""
            SET unmapped_fields="load";
            FROM partial_flat_tracked
            | KEEP id, attributes.host
            """);
        assertConsistent(plan);
        EsRelation esr = findFirst(plan, EsRelation.class);
        FieldAttribute esrHost = (FieldAttribute) esr.output()
            .stream()
            .filter(a -> a.name().equals("attributes.host"))
            .findFirst()
            .orElseThrow();
        assertThat(esrHost.field(), instanceOf(PotentiallyUnmappedKeywordEsField.class));

        LogicalPlan untrackedPlan = flattenedAnalyzer().query("""
            FROM partial_flat
            | KEEP id, attributes.host
            """);
        assertConsistent(untrackedPlan);
        EsRelation untrackedEsr = findFirst(untrackedPlan, EsRelation.class);
        FieldAttribute untrackedHost = (FieldAttribute) untrackedEsr.output()
            .stream()
            .filter(a -> a.name().equals("attributes.host"))
            .findFirst()
            .orElseThrow();
        assertThat(untrackedHost.field(), not(instanceOf(PotentiallyUnmappedKeywordEsField.class)));
    }

    public void testUnionAllAlignsFlattenedKeysAcrossSiblingBranches() {
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM (FROM flat | KEEP id, attributes.host), (FROM flat)
            | KEEP id, attributes.host
            """);
        assertConsistent(plan.transformUp(MergePlan.class, MergeBranchAlignment::alignBranches));
        List<EsRelation> relations = findAll(plan, EsRelation.class);
        assertThat(relations.size(), equalTo(2));
        for (EsRelation esr : relations) {
            assertThat(Expressions.names(esr.output()), hasItem("attributes.host"));
        }
    }

    public void testNestedExpandResolvesNestedFlattenedKeyAndDropBeforeExpand() {
        assumeTrue("nested feature flag required", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM nested_flat
            | DROP id
            | NESTED_EXPAND items
            | WHERE items.attrs.color == "red"
            | KEEP items.sku, items.attrs.color
            """);
        assertConsistent(plan);
        NestedExpand expand = findFirst(plan, NestedExpand.class);
        assertThat(Expressions.names(expand.expanded()), hasItem("items.attrs.color"));
        assertThat(expand.paths(), hasItem("attrs.color"));
    }

    public void testNestedAnyResolvesNestedFlattenedKeyAndRespectsEvalShadowing() {
        assumeTrue("nested feature flag required", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        LogicalPlan plan = flattenedAnalyzer().query("""
            FROM nested_flat
            | WHERE NESTED_ANY(items, items.attrs.color == "red")
            | KEEP id
            """);
        assertConsistent(plan);

        flattenedAnalyzer().error("""
            FROM nested_flat
            | EVAL items.attrs.color = "x", ok = NESTED_ANY(items, items.attrs.color == "red")
            | KEEP id, ok
            """, containsString("Field [items.attrs.color] is outside the nested scope"));
    }

    public void testFeatureFlagDisabledDoesNotMaterializeFlattenedKey() {
        flattenedAnalyzer(false).error("""
            FROM flat
            | KEEP id, attributes.host
            """, containsString("Unknown column [attributes.host]"));
    }

    private TestAnalyzer flattenedAnalyzer() {
        return flattenedAnalyzer(true);
    }

    private TestAnalyzer flattenedAnalyzer(boolean flattenedKeysEnabled) {
        return analyzer().configuration(TEST_CFG.withFlattenedKeys(flattenedKeysEnabled))
            .addIndex("flat", resolution("flat", flatIndex("flat", IndexMode.STANDARD)))
            .addIndex("plain", resolution("plain", index("plain", IndexMode.STANDARD, field("id", "keyword"))))
            .addIndex(
                "partial_flat",
                resolution(
                    "partial_flat",
                    false,
                    flatIndex("partial_flat_a", IndexMode.STANDARD),
                    index("partial_flat_b", IndexMode.STANDARD, field("id", "keyword"))
                )
            )
            .addIndex(
                "partial_flat_tracked",
                resolution(
                    "partial_flat_tracked",
                    true,
                    flatIndex("partial_flat_a", IndexMode.STANDARD),
                    index("partial_flat_b", IndexMode.STANDARD, field("id", "keyword"))
                )
            )
            .addIndex(
                "nested_flat",
                resolution(
                    "nested_flat",
                    index(
                        "nested_flat",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("attributes", "flattened"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.attrs", "flattened")
                    )
                )
            )
            .addLookupIndex("flat_lookup", resolution("flat_lookup", flatIndex("flat_lookup", IndexMode.LOOKUP)))
            .stripErrorPrefix(true)
            .minimumTransportVersion(TransportVersion.current());
    }

    private static FieldCapabilitiesIndexResponse flatIndex(String name, IndexMode mode) {
        return index(name, mode, field("id", "keyword"), field("attributes", "flattened"));
    }

    private static IndexResolution resolution(String pattern, FieldCapabilitiesIndexResponse... indices) {
        return resolution(pattern, false, indices);
    }

    private static IndexResolution resolution(
        String pattern,
        boolean trackUnmappedFieldIndices,
        FieldCapabilitiesIndexResponse... indices
    ) {
        return mergedResolution(
            pattern,
            FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build(),
            trackUnmappedFieldIndices
        );
    }

    private static FieldCapabilitiesIndexResponse index(String name, IndexMode mode, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> map = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            map.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(name, name, map, true, mode, 1, 0, 1L, 1L, null);
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static void assertConsistent(LogicalPlan plan) {
        Failures failures = new Failures();
        plan.forEachDown(node -> PlanConsistencyChecker.checkPlan(node, failures));
        assertThat(failures.failures(), is(empty()));
    }

    private static <T extends LogicalPlan> T findFirst(LogicalPlan plan, Class<T> type) {
        List<T> found = findAll(plan, type);
        assertFalse("expected a " + type.getSimpleName() + " in " + plan, found.isEmpty());
        return found.getFirst();
    }

    private static <T extends LogicalPlan> List<T> findAll(LogicalPlan plan, Class<T> type) {
        List<T> found = new ArrayList<>();
        plan.forEachDown(type, found::add);
        return found;
    }
}
