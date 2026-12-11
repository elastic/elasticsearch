/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mergedResolution;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Binding and rejection of {@code NESTED_EXPAND} during analysis. The mappings go through
 * {@link org.elasticsearch.xpack.esql.session.IndexResolver} from field caps, so the nested scope fields the command reads
 * are built as they are for a real query.
 * <ul>
 *     <li>{@code ne}: {@code id}, nested {@code items} with {@code sku}, {@code qty}, {@code loc} and nested {@code items.parts},
 *     and nested {@code events} with {@code start}.</li>
 *     <li>{@code ne_orders}: only {@code id}.</li>
 *     <li>{@code ne_lookup}: a lookup index with {@code id} and nested {@code items}.</li>
 *     <li>{@code ne_lookup_rt}: a lookup index with {@code id}, a runtime {@code long} {@code items.qty} and a {@code long}
 *     {@code items.calc}, resolved without nested fields as every lookup index is.</li>
 *     <li>{@code ne_conflict}: two indices, one maps {@code items.sub} as an object and the other as nested.</li>
 *     <li>{@code ne_rt}: nested {@code items} with {@code sku}, and a runtime {@code long} {@code items.calc}.</li>
 *     <li>{@code ne_rt_mix}: two indices, one defines {@code items.calc} as a runtime field and the other maps it as a child of
 *     nested {@code items}.</li>
 *     <li>{@code ne_rt_types}: as {@code ne_rt_mix}, but the child is a {@code keyword} and the runtime field a {@code long}.</li>
 *     <li>{@code ne_rt_conflicts}: four indices, two define {@code items.v} as a runtime {@code long} and {@code keyword} and two
 *     map it as a {@code long} and {@code keyword} child of nested {@code items}.</li>
 *     <li>{@code ne_rt_qty}: {@code id} and nested {@code items}, with a runtime {@code long} {@code items.qty}.</li>
 *     <li>{@code ne_rt_qty_mix}: {@code ne} and {@code ne_rt_qty}.</li>
 *     <li>{@code ne_rt_dates}: two indices, one defines {@code items.ts} as a runtime {@code date} and the other maps it as a
 *     {@code date_nanos} child of nested {@code items}.</li>
 *     <li>{@code ne_rt_cross}: two indices, one defines {@code items.a} as a runtime field and maps {@code items.b} as a child of
 *     nested {@code items}, and the other the other way around.</li>
 *     <li>{@code ne_rt_names}: as {@code ne_rt_mix}, for two names, {@code items.v} and {@code items.v$1}.</li>
 *     <li>{@code ne_rt_cast}: three indices, one defines {@code items.calc} as a runtime {@code long} and the others map it as a
 *     child of nested {@code items}, a {@code keyword} and a {@code long}.</li>
 *     <li>{@code ne_ts}: a time-series index with nested {@code items}.</li>
 *     <li>{@code ne_types}: two indices that disagree on the type of {@code v} and {@code items.v} ({@code integer} and
 *     {@code keyword}), and of {@code n} and {@code items.n} ({@code short} and {@code integer}); {@code items.small} is a
 *     {@code short} in both.</li>
 * </ul>
 */
public class AnalyzerNestedExpandTests extends AnalyzerTestCase {
    public AnalyzerNestedExpandTests(VersionMode versionMode) {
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

    public void testBindsChildColumns() {
        NestedExpand expand = expand(nestedAnalyzer().query("FROM ne | NESTED_EXPAND items"));
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.loc", "items.qty", "items.sku"));
        assertThat(expand.paths(), contains("loc", "qty", "sku"));
        assertThat(types(expand.expanded()), contains(DataType.GEO_POINT, DataType.LONG, DataType.KEYWORD));
    }

    /** The children leave the private schema as ordinary columns. The rest of the private schema stays out of the output. */
    public void testOutputHasNoNestedScope() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | NESTED_EXPAND items");
        assertThat(names(plan.output()), hasItems("id", "items.qty", "items.sku"));
        assertThat(names(plan.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))));
        plan.forEachDown(
            EsRelation.class,
            relation -> assertThat(names(relation.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))))
        );
    }

    public void testConflictingChildIsAmbiguousLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE v IS NOT NULL",
            equalTo(
                "1:23: Cannot use field [v] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_a], [keyword] in [ne_types_b]"
            )
        );
        nestedAnalyzer().error(
            "FROM ne_types | NESTED_EXPAND items | WHERE items.v IS NOT NULL",
            equalTo(
                "1:45: Cannot use field [items.v] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_a], [keyword] in [ne_types_b]"
            )
        );
    }

    public void testChildWithSmallNumericTypesConflictsLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_types | WHERE n IS NOT NULL",
            equalTo(
                "1:23: Cannot use field [n] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_b], [short] in [ne_types_a]"
            )
        );
        nestedAnalyzer().error(
            "FROM ne_types | NESTED_EXPAND items | WHERE items.n IS NOT NULL",
            equalTo(
                "1:45: Cannot use field [items.n] due to ambiguities being mapped as [2] incompatible types: "
                    + "[integer] in [ne_types_b], [short] in [ne_types_a]"
            )
        );
    }

    public void testSmallNumericChildIsWidenedLikeAnOrdinaryColumn() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | NESTED_EXPAND items | KEEP items.small");
        assertThat(plan.output().getFirst().dataType(), equalTo(DataType.INTEGER));
    }

    public void testCastOfConflictingChildIsGeneratedByTheExpansion() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x");
        NestedExpand expand = expand(plan);
        List<String> names = names(expand.expanded());
        int generated = names.indexOf("$$items.v$converted_to$long");
        assertThat(names, hasItem("$$items.v$converted_to$long"));
        assertThat(expand.paths().get(generated), equalTo("v"));
        assertThat(expand.expanded().get(generated).dataType(), equalTo(DataType.LONG));
        assertThat(((FieldAttribute) expand.expanded().get(generated)).field(), instanceOf(UnionTypeEsField.class));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        assertThat(names(relations.getFirst().output()), everyItem(not(containsString("converted_to"))));
    }

    public void testSameCastOfConflictingChildIsGeneratedOnce() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v), y = TO_LONG(items.v) + 1 | KEEP x, y"
        );
        assertThat(names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(), hasSize(1));
    }

    public void testDifferentCastsOfConflictingChildAreGeneratedSeparately() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v), y = TO_STRING(items.v) | KEEP x, y"
        );
        assertThat(
            names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(),
            contains("$$items.v$converted_to$long", "$$items.v$converted_to$keyword")
        );
    }

    public void testCastAfterKeepIsCarriedThroughTheProjection() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_types | NESTED_EXPAND items | KEEP items.small, items.v | EVAL x = TO_LONG(items.v) | KEEP x"
        );
        assertThat(names(expand(plan).expanded()), hasItem("$$items.v$converted_to$long"));
        assertConsistent(plan);
    }

    public void testSeveralCastsAfterKeepAreCarriedThroughEveryProjection() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_types | NESTED_EXPAND items | KEEP items.small, items.v | EVAL a = TO_LONG(items.v) | KEEP a, items.v "
                + "| EVAL b = TO_STRING(items.v) | KEEP a, b"
        );
        assertThat(
            names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(),
            contains("$$items.v$converted_to$long", "$$items.v$converted_to$keyword")
        );
        assertConsistent(plan);
    }

    public void testMatchOnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id",
            containsString("Full-text matching on expanded nested fields is not supported yet")
        );
    }

    public void testMatchPhraseOnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE MATCH_PHRASE(items.sku, \"a\") | KEEP id",
            containsString("Full-text matching on expanded nested fields is not supported yet")
        );
    }

    public void testMatchOperatorOnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE items.sku : \"a\" | KEEP id",
            containsString("Full-text matching on expanded nested fields is not supported yet")
        );
    }

    public void testMatchOnRenamedExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | RENAME items.sku AS s | WHERE MATCH(s, \"a\") | KEEP id",
            containsString("Full-text matching on expanded nested fields is not supported yet")
        );
    }

    public void testMatchOnParentFieldAroundExpansionIsAccepted() {
        nestedAnalyzer().query("FROM ne | WHERE MATCH(id, \"1\") | NESTED_EXPAND items | KEEP id, items.sku");
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE MATCH(id, \"1\") | KEEP id, items.sku");
    }

    public void testObjectInOneIndexAndLeafInAnotherIsNotAConflict() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_objleaf | NESTED_EXPAND items | WHERE items.code == \"x\" | KEEP items.code, items.code.label"
        );
        assertThat(names(plan.output()), contains("items.code", "items.code.label"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD));
    }

    public void testWithoutNestedExpandChildrenAreUnknown() {
        nestedAnalyzer().error("FROM ne | KEEP items.sku", equalTo("1:16: Unknown column [items.sku]"));
    }

    public void testMappedChildBeforeExpansionIsUnknown() {
        nestedAnalyzer().error("FROM ne | WHERE items.sku == \"a\" | NESTED_EXPAND items", equalTo("1:17: Unknown column [items.sku]"));
    }

    public void testUndeclaredNameBeforeExpansionLoadsFromParent() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL u = items.undeclared | NESTED_EXPAND items | KEEP id, u"
        );
        assertLoadedFromParent(plan);
    }

    public void testUndeclaredNameAfterExpansionLoadsFromParent() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | NESTED_EXPAND items | EVAL u = items.undeclared | KEEP id, u"
        );
        assertLoadedFromParent(plan);
    }

    /**
     * The {@code LOAD_ALL} command allow-list checks a view body under the view's own mode, not the caller's: a command that
     * {@code LOAD_ALL} does not support, here {@code NESTED_EXPAND}, is allowed in a view the caller reads with {@code LOAD_ALL}, but
     * still rejected in a plain subquery next to it, which the caller's mode does reach. It is tested here because this is the
     * fixture that has a command that {@code LOAD_ALL} does not support, now that {@code ROW} and {@code TS} are supported.
     */
    public void testLoadAllCommandAllowListStopsAtView() {
        String body = "FROM ne | NESTED_EXPAND items";
        nestedAnalyzer().addView("v", body).statement("SET unmapped_fields=\"load_all\"; FROM v");
        nestedAnalyzer().addView("v", body)
            .statementError(
                "SET unmapped_fields=\"load_all\"; FROM v, (" + body + ")",
                containsString(Verifier.loadAllUnsupportedCommandMessage("NestedExpand"))
            );
    }

    public void testLoadAllRejectsNestedExpandWithUndeclaredNameBeforeExpansion() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"load_all\"; FROM ne | EVAL u = items.undeclared | NESTED_EXPAND items | KEEP id, u",
            containsString("line 1:71: " + Verifier.loadAllUnsupportedCommandMessage("NestedExpand"))
        );
    }

    public void testLoadAllRejectsNestedExpandWithUndeclaredNameAfterExpansion() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"load_all\"; FROM ne | NESTED_EXPAND items | EVAL u = items.undeclared | KEEP id, u",
            containsString("line 1:43: " + Verifier.loadAllUnsupportedCommandMessage("NestedExpand"))
        );
    }

    public void testUndeclaredNameBeforeExpansionIsNullified() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"nullify\"; FROM ne | EVAL u = items.undeclared | NESTED_EXPAND items | KEEP id, u"
        );
        assertNullified(plan);
    }

    public void testUndeclaredNameAfterExpansionIsNullified() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"nullify\"; FROM ne | NESTED_EXPAND items | EVAL u = items.undeclared | KEEP id, u"
        );
        assertNullified(plan);
    }

    public void testUnknownField() {
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND missing", equalTo("1:25: Unknown column [missing]"));
    }

    public void testNotNestedField() {
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND id", equalTo("1:25: NESTED_EXPAND requires a mapped nested field, not [id]"));
    }

    public void testChildOfNestedField() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items.sku",
            equalTo("1:25: NESTED_EXPAND requires a mapped nested field, not [items.sku]")
        );
    }

    public void testOneNestingLevel() {
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND items.parts", equalTo("1:25: NESTED_EXPAND supports one nesting level"));
    }

    /** A second collection keeps its private schema after the first expands, so it can be expanded in turn. */
    public void testSiblingCollection() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | NESTED_EXPAND events");
        NestedExpand events = expand(plan);
        assertThat(events.path(), equalTo("events"));
        assertThat(names(events.expanded()), contains("events.start"));
        NestedExpand items = expand(events.child());
        assertThat(items.path(), equalTo("items"));
        assertThat(names(plan.output()), hasItems("items.sku", "events.start"));
    }

    public void testSameCollectionTwice() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | NESTED_EXPAND items",
            equalTo("1:47: NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    /** The lookup index's documents are not the rows being read, so the collection it brings has no children for them. */
    public void testCollectionOfALookupIndex() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items",
            equalTo("1:62: NESTED_EXPAND cannot read [items] from a LOOKUP JOIN index; that index's documents are not the rows being read")
        );
    }

    public void testCollectionOfTheDrivingIndexAfterALookupJoin() {
        NestedExpand expand = expand(nestedAnalyzer().query("FROM ne | LOOKUP JOIN ne_lookup_note ON id | NESTED_EXPAND items"));
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.loc", "items.qty", "items.sku"));
    }

    /** A STATS replaces the rows with groups, which have no child documents, and its output has no collection to expand. */
    public void testAfterStats() {
        nestedAnalyzer().error("FROM ne | STATS c = COUNT(*) BY id | NESTED_EXPAND items", equalTo("1:52: Unknown column [items]"));
    }

    /** An INLINE STATS keeps the parent columns, collection included, but its rows are computed from the groups. */
    public void testAfterInlineStats() {
        nestedAnalyzer().error(
            "FROM ne | INLINE STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            equalTo("1:59: NESTED_EXPAND reads each row's nested documents, so it cannot follow [INLINE STATS c = COUNT(*) BY id]")
        );
    }

    /** A column named like the collection replaces it, and reading its children would contradict that column. */
    public void testColumnNamedLikeTheCollection() {
        nestedAnalyzer().error(
            "FROM ne | EVAL items = 1 | NESTED_EXPAND items",
            equalTo("1:42: NESTED_EXPAND cannot use [items]: a column of that name replaces it here")
        );
    }

    /** Each child's path comes from the first index, so another index nesting it elsewhere would read nulls there. */
    public void testIndicesDisagreeOnTheNestedPath() {
        nestedAnalyzer().error(
            "FROM ne_conflict | NESTED_EXPAND items",
            equalTo(
                "1:34: NESTED_EXPAND cannot read [items.sub]: its nested path is [items.sub] in [ne_conflict_nested] "
                    + "but [items] in [ne_conflict_object]"
            )
        );
    }

    public void testRuntimeFieldNamedUnderTheCollectionIsNotExpanded() {
        NestedExpand expand = expand(nestedAnalyzer().query("FROM ne_rt | NESTED_EXPAND items"));
        assertThat(names(expand.expanded()), contains("items.sku"));
    }

    public void testRuntimeFieldNamedUnderTheCollectionIsAnOrdinaryColumnAfterExpansion() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt | NESTED_EXPAND items | KEEP id, items.sku, items.calc");
        assertThat(names(plan.output()), contains("id", "items.sku", "items.calc"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD, DataType.LONG));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(names(relations.getFirst().output()), hasItem("items.calc"));
        assertConsistent(plan);
    }

    public void testRuntimeFieldNamedUnderTheCollectionIsAnOrdinaryColumnBeforeExpansion() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt | WHERE items.calc > 1 | NESTED_EXPAND items | KEEP id, items.calc");
        assertThat(names(plan.output()), contains("id", "items.calc"));
        assertThat(names(expand(plan).expanded()), contains("items.sku"));
    }

    public void testRuntimeFieldNamedUnderTheCollectionIsNotAChildInAnEval() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt | NESTED_EXPAND items | EVAL c = items.calc + 1 | KEEP id, c");
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.LONG));
    }

    public void testUndeclaredNameStillLoadsFromTheParentNextToARuntimeField() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne_rt | NESTED_EXPAND items | EVAL u = items.undeclared, c = items.calc | KEEP id, u, c"
        );
        assertThat(names(expand(plan).expanded()), contains("items.sku"));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(names(relations.getFirst().output()), hasItems("items.undeclared", "items.calc"));
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsOneColumnAfterTheExpansion() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_mix | NESTED_EXPAND items | KEEP id, items.sku, items.calc");
        assertThat(names(plan.output()), contains("id", "items.sku", "items.calc"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD, DataType.LONG));
        assertConsistent(plan);
    }

    public void testBothOwnersOfANameAreReadAndMerged() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_mix | NESTED_EXPAND items");
        List<Eval> evals = new ArrayList<>();
        plan.forEachDown(Eval.class, evals::add);
        assertThat(evals, hasSize(2));
        Eval merge = evals.getFirst();
        assertThat(merge.child(), instanceOf(NestedExpand.class));
        assertThat(merge.fields(), hasSize(1));
        assertThat(merge.fields().getFirst().name(), equalTo("items.calc"));
        assertThat(merge.fields().getFirst().child(), instanceOf(Coalesce.class));
        Eval parentValue = evals.get(1);
        assertThat(parentValue.fields(), hasSize(1));
        assertThat(parentValue.fields().getFirst().child(), instanceOf(FieldAttribute.class));
        assertThat(parentValue.fields().getFirst().synthetic(), is(true));
        assertThat(names(expand(plan).expanded()), contains("items.calc", "items.sku"));
        assertConsistent(plan);
    }

    public void testTheParentValueKeptForAMergedNameIsHidden() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_mix | NESTED_EXPAND items | KEEP *");
        assertThat(names(plan.output()), everyItem(not(startsWith(Attribute.SYNTHETIC_ATTRIBUTE_NAME_PREFIX))));
    }

    public void testTheParentValueKeptForAMergedNameDoesNotReplaceAQueryColumnOfThatName() {
        String taken = Attribute.rawTemporaryName("nested_expand", "parent", "items.calc");
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_rt_mix | EVAL `" + taken + "` = \"keep me\" | NESTED_EXPAND items | KEEP id, `" + taken + "`, items.calc"
        );
        assertThat(names(plan.output()), contains("id", taken, "items.calc"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD, DataType.LONG));
        assertConsistent(plan);
    }

    public void testTheParentValuesKeptForTwoMergedNamesHaveDifferentNames() {
        String taken = Attribute.rawTemporaryName("nested_expand", "parent", "items.v");
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_rt_names | EVAL `" + taken + "` = \"keep me\" | NESTED_EXPAND items | KEEP id, `" + taken + "`, items.v, `items.v$1`"
        );
        List<Eval> evals = new ArrayList<>();
        plan.forEachDown(Eval.class, evals::add);
        assertThat(evals, hasSize(3));
        Set<String> parentValues = new HashSet<>(names(evals.get(1).output()));
        parentValues.removeAll(names(evals.get(2).output()));
        assertThat(parentValues, hasSize(2));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD, DataType.LONG, DataType.LONG));
        assertConsistent(plan);
    }

    public void testChildNameLoadedFromTheParentIsNotMergedWithTheChild() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL e = items.sku | NESTED_EXPAND items | KEEP id, e, items.sku"
        );
        List<Coalesce> merges = new ArrayList<>();
        plan.forEachExpressionDown(Coalesce.class, merges::add);
        assertThat(merges, is(empty()));
        assertThat(names(expand(plan).expanded()), hasItem("items.sku"));
    }

    public void testRuntimeFieldRenamedOrDroppedBeforeTheExpansionIsNotMergedWithTheChild() {
        for (String query : List.of(
            "FROM ne_rt_mix | RENAME items.calc AS saved | NESTED_EXPAND items | KEEP id, saved, items.calc",
            "FROM ne_rt_mix | DROP items.calc | NESTED_EXPAND items | KEEP id, items.calc"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            List<Coalesce> merges = new ArrayList<>();
            plan.forEachExpressionDown(Coalesce.class, merges::add);
            assertThat(query, merges, is(empty()));
            assertThat(query, names(expand(plan).expanded()), hasItem("items.calc"));
        }
    }

    public void testLookupJoinColumnNamedLikeARuntimeFieldIsNotMergedWithTheChild() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_rt_mix | LOOKUP JOIN ne_lookup_rt ON id | NESTED_EXPAND items | KEEP id, items.calc"
        );
        List<Coalesce> merges = new ArrayList<>();
        plan.forEachExpressionDown(Coalesce.class, merges::add);
        assertThat(merges, is(empty()));
    }

    public void testNamesOnlyOneIndexOwnsAreNotMerged() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt | NESTED_EXPAND items");
        List<Eval> evals = new ArrayList<>();
        plan.forEachDown(Eval.class, evals::add);
        assertThat(evals, is(empty()));
    }

    public void testRuntimeDateAndChildDateNanosAreReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_dates | NESTED_EXPAND items | KEEP id, items.ts");
        assertThat(names(plan.output()), contains("id", "items.ts"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.DATE_NANOS));
    }

    public void testRuntimeFieldInOneIndexAndChildOfAnotherTypeInAnotherDoesNotStopAnExpansionThatDoesNotUseIt() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_types | NESTED_EXPAND items | KEEP id");
        assertThat(names(plan.output()), contains("id"));
    }

    public void testRuntimeFieldInOneIndexAndChildOfAnotherTypeInAnotherIsKeptAsUnsupported() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_types | NESTED_EXPAND items | KEEP id, items.calc");
        assertThat(names(plan.output()), contains("id", "items.calc"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.UNSUPPORTED));
    }

    public void testRuntimeFieldInOneIndexAndChildOfAnotherTypeInAnotherIsAnErrorWhenUsed() {
        for (String query : List.of(
            "FROM ne_rt_types | NESTED_EXPAND items | WHERE items.calc == \"a\" | KEEP id",
            "FROM ne_rt_types | NESTED_EXPAND items | EVAL s = TO_STRING(items.calc) | KEEP s"
        )) {
            nestedAnalyzer().error(
                query,
                containsString(
                    "NESTED_EXPAND cannot read [items.calc]: it is a runtime field of type [long] in some indices and a field of "
                        + "nested [items] of type [keyword] in others"
                )
            );
        }
    }

    public void testRuntimeFieldAndChildEachOfTwoTypesDoNotStopAnExpansionThatDoesNotUseThem() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_conflicts | NESTED_EXPAND items | KEEP id");
        assertThat(names(plan.output()), contains("id"));
    }

    public void testRuntimeFieldAndChildEachOfTwoTypesAreKeptAsUnsupported() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_rt_conflicts | NESTED_EXPAND items | KEEP id, items.v");
        assertThat(names(plan.output()), contains("id", "items.v"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.UNSUPPORTED));
        plan.forEachExpressionDown(Coalesce.class, coalesce -> fail("unexpected " + coalesce));
    }

    public void testRuntimeFieldAndChildEachOfTwoTypesAreAnErrorWhenUsed() {
        nestedAnalyzer().error(
            "FROM ne_rt_conflicts | NESTED_EXPAND items | EVAL s = TO_STRING(items.v) | KEEP s",
            containsString(
                "NESTED_EXPAND cannot read [items.v]: it is a runtime field of type [keyword, long] in some indices and a field of "
                    + "nested [items] of type [keyword, long] in others"
            )
        );
    }

    public void testNodeThatDoesNotReportRuntimeFieldsStillExpands() {
        TransportVersion beforeRuntimeFields = TransportVersionUtils.getPreviousVersion(FieldCapabilities.FIELD_CAPS_RUNTIME_FIELD);
        assumeTrue("the nested expansion is older than runtime fields in field caps", beforeRuntimeFields.supports(NestedExpand.VERSION));
        NestedExpand expand = expand(nestedAnalyzer().minimumTransportVersion(beforeRuntimeFields).query("FROM ne | NESTED_EXPAND items"));
        assertThat(expand.bound(), is(true));
    }

    public void testOlderNode() {
        nestedAnalyzer().minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(NestedExpand.VERSION))
            .error("FROM ne | NESTED_EXPAND items", equalTo("1:25: NESTED_EXPAND requires all nodes to support nested expansion"));
    }

    public void testBeforeTimeSeriesStats() {
        nestedAnalyzer().error(
            "TS ne_ts | NESTED_EXPAND items | STATS max(cpu)",
            equalTo(
                "1:12: nested_expand [NESTED_EXPAND items] in the time-series before the first aggregation [STATS max(cpu)] is not allowed"
            )
        );
    }

    private TestAnalyzer nestedAnalyzer() {
        return nestedAnalyzer(minimumVersionAtLeast(NestedExpand.VERSION));
    }

    /** An analyzer over the indices this class describes. */
    public static TestAnalyzer nestedAnalyzer(TransportVersion minimumVersion) {
        return EsqlTestUtils.analyzer()
            .addIndex("ne", resolution("ne", nestedIndex()))
            .addIndex("ne_orders", resolution("ne_orders", index("ne_orders", IndexMode.STANDARD, field("id", "keyword"))))
            .addIndex(
                "ne_conflict",
                resolution(
                    "ne_conflict",
                    index(
                        "ne_conflict_object",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.sub", "object"),
                        field("items.sub.v", "keyword")
                    ),
                    index(
                        "ne_conflict_nested",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.sub", "nested"),
                        field("items.sub.v", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_objleaf",
                resolution(
                    "ne_objleaf",
                    index("ne_objleaf_leaf", IndexMode.STANDARD, field("items", "nested"), field("items.code", "keyword")),
                    index(
                        "ne_objleaf_object",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.code", "object"),
                        field("items.code.label", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_types",
                resolution("ne_types", typesIndex("ne_types_a", "integer", "short"), typesIndex("ne_types_b", "keyword", "integer"))
            )
            .addIndex(
                "ne_rt",
                resolution(
                    "ne_rt",
                    index(
                        "ne_rt",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build()
                    )
                )
            )
            .addIndex(
                "ne_rt_mix",
                resolution(
                    "ne_rt_mix",
                    index(
                        "ne_rt_mix_a",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build()
                    ),
                    index(
                        "ne_rt_mix_b",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.calc", "long")
                    )
                )
            )
            .addIndex(
                "ne_rt_qty",
                resolution(
                    "ne_rt_qty",
                    index(
                        "ne_rt_qty",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.qty", "long").isRuntimeField(true).build()
                    )
                )
            )
            .addIndex(
                "ne_rt_conflicts",
                resolution(
                    "ne_rt_conflicts",
                    runtimeVIndex("ne_rt_conflicts_rt_long", "long"),
                    runtimeVIndex("ne_rt_conflicts_rt_keyword", "keyword"),
                    index(
                        "ne_rt_conflicts_long",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.v", "long")
                    ),
                    index(
                        "ne_rt_conflicts_keyword",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.v", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_rt_qty_mix",
                resolution(
                    "ne_rt_qty_mix",
                    nestedIndex(),
                    index(
                        "ne_rt_qty",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.qty", "long").isRuntimeField(true).build()
                    )
                )
            )
            .addIndex(
                "ne_rt_types",
                resolution(
                    "ne_rt_types",
                    index(
                        "ne_rt_types_a",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build()
                    ),
                    index(
                        "ne_rt_types_b",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.calc", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_rt_cross",
                resolution(
                    "ne_rt_cross",
                    index(
                        "ne_rt_cross_a",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.a", "long").isRuntimeField(true).build(),
                        field("items.b", "long")
                    ),
                    index(
                        "ne_rt_cross_b",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.a", "long"),
                        new IndexFieldCapabilitiesBuilder("items.b", "long").isRuntimeField(true).build()
                    )
                )
            )
            .addIndex(
                "ne_rt_names",
                resolution(
                    "ne_rt_names",
                    index(
                        "ne_rt_names_a",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.v", "long").isRuntimeField(true).build(),
                        new IndexFieldCapabilitiesBuilder("items.v$1", "long").isRuntimeField(true).build()
                    ),
                    index(
                        "ne_rt_names_b",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.v", "long"),
                        field("items.v$1", "long")
                    )
                )
            )
            .addIndex(
                "ne_rt_cast",
                resolution(
                    "ne_rt_cast",
                    index(
                        "ne_rt_cast_a",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.calc", "long").isRuntimeField(true).build()
                    ),
                    index(
                        "ne_rt_cast_b",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.calc", "keyword")
                    ),
                    index("ne_rt_cast_c", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.calc", "long"))
                )
            )
            .addIndex(
                "ne_price",
                resolution(
                    "ne_price",
                    index(
                        "ne_price",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.price", "double")
                    )
                )
            )
            .addIndex("ne_rt_dates", resolution("ne_rt_dates", datesIndex("ne_rt_dates_a", "date", "date_nanos")))
            .addIndex("ne_ts", resolution("ne_ts", timeSeriesIndex()))
            .addLookupIndex(
                "ne_lookup",
                resolution(
                    "ne_lookup",
                    index("ne_lookup", IndexMode.LOOKUP, field("id", "keyword"), field("items", "nested"), field("items.qty", "long"))
                )
            )
            .addLookupIndex(
                "ne_lookup_rt",
                resolution(
                    "ne_lookup_rt",
                    index(
                        "ne_lookup_rt",
                        IndexMode.LOOKUP,
                        field("id", "keyword"),
                        new IndexFieldCapabilitiesBuilder("items.qty", "long").isRuntimeField(true).build(),
                        field("items.calc", "long")
                    )
                )
            )
            .addLookupIndex(
                "ne_lookup_note",
                resolution("ne_lookup_note", index("ne_lookup_note", IndexMode.LOOKUP, field("id", "keyword"), field("note", "keyword")))
            )
            .stripErrorPrefix(true)
            .minimumTransportVersion(minimumVersion);
    }

    /** A runtime {@code items.ts} of {@code runtimeType} in one index and a nested child of {@code childType} in another. */
    private static FieldCapabilitiesIndexResponse[] datesIndex(String runtimeIndex, String runtimeType, String childType) {
        return new FieldCapabilitiesIndexResponse[] {
            index(
                runtimeIndex,
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("items", "nested"),
                new IndexFieldCapabilitiesBuilder("items.ts", runtimeType).isRuntimeField(true).build()
            ),
            index(
                runtimeIndex + "_child",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("items", "nested"),
                field("items.ts", childType)
            ) };
    }

    private static FieldCapabilitiesIndexResponse nestedIndex() {
        return index(
            "ne",
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.qty", "long"),
            field("items.loc", "geo_point"),
            field("items.parts", "nested"),
            field("items.parts.pn", "keyword"),
            field("events", "nested"),
            field("events.start", "long")
        );
    }

    private static FieldCapabilitiesIndexResponse runtimeVIndex(String name, String type) {
        return index(
            name,
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            new IndexFieldCapabilitiesBuilder("items.v", type).isRuntimeField(true).build()
        );
    }

    private static FieldCapabilitiesIndexResponse typesIndex(String name, String vType, String nType) {
        return index(
            name,
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("v", vType),
            field("n", nType),
            field("items", "nested"),
            field("items.v", vType),
            field("items.n", nType),
            field("items.small", "short")
        );
    }

    private static FieldCapabilitiesIndexResponse timeSeriesIndex() {
        return index(
            "ne_ts",
            IndexMode.TIME_SERIES,
            field("@timestamp", "date"),
            new IndexFieldCapabilitiesBuilder("host", "keyword").isDimension(true).build(),
            new IndexFieldCapabilitiesBuilder("cpu", "long").metricType(TimeSeriesParams.MetricType.GAUGE).build(),
            field("items", "nested"),
            field("items.qty", "long")
        );
    }

    private static IndexResolution resolution(String pattern, FieldCapabilitiesIndexResponse... indices) {
        return mergedResolution(pattern, FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build());
    }

    private static FieldCapabilitiesIndexResponse index(String name, IndexMode mode, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(name, name, byName, true, mode, 1, 0, 1L, 1L, null);
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static void assertLoadedFromParent(LogicalPlan plan) {
        assertThat(names(expand(plan).expanded()), not(hasItem("items.undeclared")));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        assertThat(names(relations.getFirst().output()), hasItem("items.undeclared"));
    }

    private static void assertNullified(LogicalPlan plan) {
        assertThat(names(expand(plan).expanded()), not(hasItem("items.undeclared")));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        List<Attribute> nullified = relations.getFirst().output().stream().filter(a -> a.name().equals("items.undeclared")).toList();
        assertThat(nullified, hasSize(1));
        assertThat(nullified.getFirst().dataType(), equalTo(DataType.NULL));
    }

    private static void assertConsistent(LogicalPlan plan) {
        Failures failures = new Failures();
        plan.forEachDown(node -> PlanConsistencyChecker.checkPlan(node, failures));
        assertThat(failures.failures(), is(empty()));
    }

    private static NestedExpand expand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }

}
