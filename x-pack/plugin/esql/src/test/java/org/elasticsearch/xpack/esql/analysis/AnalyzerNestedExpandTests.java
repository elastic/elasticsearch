/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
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
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
import static org.hamcrest.Matchers.nullValue;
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
 *     <li>{@code ne_text}: nested {@code items} with {@code note}, a {@code text} field that reports the {@code standard} analyzer,
 *     {@code legacy}, a {@code text} field that reports none, {@code gapped}, one with a {@code position_increment_gap} of 7, and
 *     {@code title}, one with the {@code english} analyzer and a {@code position_increment_gap} of 50.</li>
 *     <li>{@code ne_rt}: nested {@code items} with {@code sku}, and a runtime {@code long} {@code items.calc}.</li>
 *     <li>{@code ne_rt_mix}: two indices, one defines {@code items.calc} as a runtime field and the other maps it as a child of
 *     nested {@code items}.</li>
 *     <li>{@code ne_rt_types}: as {@code ne_rt_mix}, but the child is a {@code keyword} and the runtime field a {@code long}.</li>
 *     <li>{@code ne_rt_qty}: {@code id} and nested {@code items}, with a runtime {@code long} {@code items.qty}.</li>
 *     <li>{@code ne_rt_qty_mix}: {@code ne} and {@code ne_rt_qty}.</li>
 *     <li>{@code ne_rt_cross}: two indices, one defines {@code items.a} as a runtime field and maps {@code items.b} as a child of
 *     nested {@code items}, and the other the other way around.</li>
 *     <li>{@code ne_rt_cast}: three indices, one defines {@code items.calc} as a runtime {@code long} and the others map it as a
 *     child of nested {@code items}, a {@code keyword} and a {@code long}.</li>
 *     <li>{@code ne_ts}: a time-series index with nested {@code items}.</li>
 *     <li>{@code ne_types}: two indices that disagree on the type of {@code v} and {@code items.v} ({@code integer} and
 *     {@code keyword}), and of {@code n} and {@code items.n} ({@code short} and {@code integer}); {@code items.small} is a
 *     {@code short} in both.</li>
 *     <li>{@code ne_types_object}: the indices of {@code ne_types}, and a third that maps {@code items.v} as an object with a
 *     {@code keyword} {@code label}.</li>
 *     <li>{@code ne_dates}: two indices that map {@code ts}, {@code items.ts} and {@code items.obj.ts} as {@code date} and
 *     {@code date_nanos}, with the other forms {@code items.ts.raw}, a {@code keyword}, and {@code items.ts.alt}, mapped as
 *     {@code items.ts} is.</li>
 *     <li>{@code ne_dates_nested}: two indices that map {@code items.sub} as an object with a {@code ts} of {@code date} and
 *     {@code date_nanos}, and a third that maps it as nested.</li>
 *     <li>{@code ne_dates_role}: two indices that map {@code items.sub.v} in the nested objects of {@code items}, with a {@code ts}
 *     of {@code date} and {@code date_nanos}, and a third that maps it in those of {@code items.sub}.</li>
 *     <li>{@code ne_dates_millis} and {@code ne_dates_nanos}: one index each, mapping them as {@code date} or {@code date_nanos}.</li>
 *     <li>{@code ne_counter}: {@code id} and nested {@code items}, whose {@code qty} is a {@code long} counter.</li>
 *     <li>{@code ne_two}: nested {@code items} and {@code events}, whose {@code v} is a {@code long} and a {@code keyword}.</li>
 *     <li>{@code ne_dates_keyword}: two indices that map them as {@code date} and {@code keyword}.</li>
 *     <li>{@code ne_dates_three}: three indices that map them as {@code date}, {@code date_nanos} and {@code keyword}.</li>
 * </ul>
 */
public class AnalyzerNestedExpandTests extends AnalyzerTestCase {
    public AnalyzerNestedExpandTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testBindsChildColumns() {
        NestedExpand expand = expand(nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items"));
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.loc", "items.qty", "items.sku"));
        assertThat(expand.paths(), contains("loc", "qty", "sku"));
        assertThat(types(expand.expanded()), contains(DataType.GEO_POINT, DataType.LONG, DataType.KEYWORD));
    }

    /** The children leave the private schema as ordinary columns. The rest of the private schema stays out of the output. */
    public void testOutputHasNoNestedScope() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items");
        assertThat(names(plan.output()), hasItems("id", "items.qty", "items.sku"));
        assertThat(names(plan.output()), everyItem(not(startsWith("$$"))));
        plan.forEachDown(EsRelation.class, relation -> assertThat(names(relation.output()), everyItem(not(startsWith("$$")))));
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
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | NESTED_EXPAND items | KEEP items.small");
        assertThat(plan.output().getFirst().dataType(), equalTo(DataType.INTEGER));
    }

    public void testCastOfConflictingChildIsGeneratedByTheExpansion() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x");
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

    /** Each index's type of a conflicting child is known only in a branch, so the child cannot be converted after a merge. */
    public void testCastOfConflictingChildAfterAMergeIsRefused() {
        for (String query : List.of(
            "FROM ne_types | FORK (WHERE id == \"1\") (WHERE id == \"2\")" + " | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x",
            "FROM ne_types, (FROM ne_types | WHERE id == \"1\") | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x"
        )) {
            nestedAnalyzer().error(
                query,
                containsString(
                    "Cannot use field [items.v] after a FORK or a subquery: the indices map it as different types, and a type "
                        + "conversion of it is not supported there yet"
                )
            );
        }
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP items.small"
        );
        assertThat(plan.output().getFirst().dataType(), equalTo(DataType.INTEGER));
    }

    /** A child that conflicts across indices and that another index maps as an object keeps both its conflict and its children. */
    public void testCastOfAConflictingChildThatAnotherIndexMapsAsAnObject() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types_object | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x, items.v.label"
        );
        assertThat(names(plan.output()), equalTo(List.of("x", "items.v.label")));
        assertThat(plan.output().get(0).dataType(), equalTo(DataType.LONG));
        assertThat(plan.output().get(1).dataType(), equalTo(DataType.KEYWORD));
        assertThat(names(expand(plan).expanded()), hasItem("$$items.v$converted_to$long"));
    }

    /** NESTED_ANY reads the same children of the collection as NESTED_EXPAND. */
    public void testNestedPredicateOverAConflictingChildThatAnotherIndexMapsAsAnObject() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types_object | WHERE NESTED_ANY(items, TO_LONG(items.v) > 0 AND items.v.label == \"a\") | KEEP id"
        );
        assertThat(names(plan.output()), equalTo(List.of("id")));
    }

    public void testSameCastOfConflictingChildIsGeneratedOnce() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v), y = TO_LONG(items.v) + 1 | KEEP x, y"
        );
        assertThat(names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(), hasSize(1));
    }

    public void testDifferentCastsOfConflictingChildAreGeneratedSeparately() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v), y = TO_STRING(items.v) | KEEP x, y"
        );
        assertThat(
            names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(),
            contains("$$items.v$converted_to$long", "$$items.v$converted_to$keyword")
        );
    }

    public void testCastAfterKeepIsCarriedThroughTheProjection() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types | NESTED_EXPAND items | KEEP items.small, items.v | EVAL x = TO_LONG(items.v) | KEEP x"
        );
        assertThat(names(expand(plan).expanded()), hasItem("$$items.v$converted_to$long"));
        assertConsistent(plan);
    }

    public void testSeveralCastsAfterKeepAreCarriedThroughEveryProjection() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_types | NESTED_EXPAND items | KEEP items.small, items.v | EVAL a = TO_LONG(items.v) | KEEP a, items.v "
                + "| EVAL b = TO_STRING(items.v) | KEEP a, b"
        );
        assertThat(
            names(expand(plan).expanded()).stream().filter(n -> n.contains("converted_to")).toList(),
            contains("$$items.v$converted_to$long", "$$items.v$converted_to$keyword")
        );
        assertConsistent(plan);
    }

    public void testDateAndDateNanosChildIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates | NESTED_EXPAND items | KEEP items.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
        assertThat(expandedField(plan, "items.ts"), instanceOf(UnionTypeEsField.class));
        assertConsistent(plan);
    }

    public void testDateAndDateNanosChildOfAnObjectIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates | NESTED_EXPAND items | KEEP items.obj.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
        assertThat(expandedField(plan, "items.obj.ts"), instanceOf(UnionTypeEsField.class));
        assertConsistent(plan);
    }

    public void testOtherFormsOfADateAndDateNanosChildAreKept() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates | NESTED_EXPAND items | KEEP items.ts, items.ts.raw, items.ts.alt");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS, DataType.KEYWORD, DataType.DATE_NANOS));
        assertThat(expandedField(plan, "items.ts"), instanceOf(UnionTypeEsField.class));
        assertThat(expandedField(plan, "items.ts.alt"), instanceOf(UnionTypeEsField.class));
        assertConsistent(plan);
    }

    /** The fields of an object that another index nests are fields of the nested objects of {@code items}, so they are read too. */
    public void testDateAndDateNanosChildOfAnObjectAnotherIndexNestsIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates_nested | NESTED_EXPAND items | KEEP items.sub.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
        assertThat(expandedField(plan, "items.sub.ts"), instanceOf(UnionTypeEsField.class));
        assertConsistent(plan);
    }

    /** Reading a date below a child of conflicting owners as {@code date_nanos} leaves that conflict, and its error, in place. */
    public void testDateAndDateNanosBelowARoleConflictKeepsTheConflict() {
        nestedAnalyzer().error(
            "FROM ne_dates_role | NESTED_EXPAND items | WHERE items.sub.v IS NOT NULL",
            containsString("Cannot use field [items.sub.v]: it is a field of nested [items.sub]")
        );
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates_role | NESTED_EXPAND items | KEEP items.sub.v.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
    }

    public void testDateAndDateNanosChildIsReadAsDateNanosLikeAnOrdinaryColumn() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates | NESTED_EXPAND items | KEEP ts, items.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS, DataType.DATE_NANOS));
    }

    public void testDateAndDateNanosChildCanBeUsedLikeAnOrdinaryColumn() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_dates | NESTED_EXPAND items | WHERE items.ts > \"2020-01-01T00:00:00Z\"::date_nanos | SORT items.ts | KEEP items.ts"
        );
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
        assertConsistent(plan);
    }

    public void testDateAndDateNanosChildCanBeCast() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_dates | NESTED_EXPAND items "
                + "| EVAL s = TO_STRING(items.ts), n = TO_DATE_NANOS(items.ts), d = TO_DATETIME(items.ts) | KEEP s, n, d"
        );
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.DATE_NANOS, DataType.DATETIME));
        assertConsistent(plan);
    }

    public void testDateChildOfASingleIndexIsADate() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates_millis | NESTED_EXPAND items | KEEP items.ts");
        assertThat(types(plan.output()), contains(DataType.DATETIME));
        assertThat(expandedField(plan, "items.ts"), not(instanceOf(UnionTypeEsField.class)));
    }

    public void testDateNanosChildOfASingleIndexIsDateNanos() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne_dates_nanos | NESTED_EXPAND items | KEEP items.ts");
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
        assertThat(expandedField(plan, "items.ts"), not(instanceOf(UnionTypeEsField.class)));
    }

    public void testDateAndKeywordChildIsAmbiguousLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_dates_keyword | WHERE ts IS NOT NULL",
            equalTo(
                "1:31: Cannot use field [ts] due to ambiguities being mapped as [2] incompatible types: "
                    + "[datetime] in [ne_dates_keyword_a], [keyword] in [ne_dates_keyword_b]"
            )
        );
        nestedAnalyzer().error(
            "FROM ne_dates_keyword | NESTED_EXPAND items | WHERE items.ts IS NOT NULL",
            equalTo(
                "1:53: Cannot use field [items.ts] due to ambiguities being mapped as [2] incompatible types: "
                    + "[datetime] in [ne_dates_keyword_a], [keyword] in [ne_dates_keyword_b]"
            )
        );
    }

    public void testDateDateNanosAndKeywordChildIsAmbiguousLikeAnOrdinaryColumn() {
        nestedAnalyzer().error(
            "FROM ne_dates_three | WHERE ts IS NOT NULL",
            equalTo(
                "1:29: Cannot use field [ts] due to ambiguities being mapped as [3] incompatible types: "
                    + "[date_nanos] in [ne_dates_three_b], [datetime] in [ne_dates_three_a], [keyword] in [ne_dates_three_c]"
            )
        );
        nestedAnalyzer().error(
            "FROM ne_dates_three | NESTED_EXPAND items | WHERE items.ts IS NOT NULL",
            equalTo(
                "1:51: Cannot use field [items.ts] due to ambiguities being mapped as [3] incompatible types: "
                    + "[date_nanos] in [ne_dates_three_b], [datetime] in [ne_dates_three_a], [keyword] in [ne_dates_three_c]"
            )
        );
    }

    public void testKeepAfterExpansionIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | KEEP id, items.sku"));
    }

    public void testRenameBeforeExpansionIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku"));
    }

    public void testDropBeforeExpansionIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | DROP id | NESTED_EXPAND items | KEEP items.sku"));
    }

    public void testRenameBeforeExpansionKeepsExpandedChildren() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne | RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku");
        assertThat(names(plan.output()), contains("x", "items.sku"));
        assertThat(names(expand(plan).expanded()), contains("items.loc", "items.qty", "items.sku"));
    }

    public void testDropBeforeTwoExpansionsIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | DROP id | NESTED_EXPAND items | NESTED_EXPAND events | KEEP items.sku"));
    }

    public void testRenameBeforeExpansionInForkBranchIsConsistent() {
        assertConsistent(
            nestedAnalyzer().query(
                "FROM ne | FORK (RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku) "
                    + "(RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku)"
            )
        );
    }

    public void testExpansionInForkBranchWithoutKeepIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | FORK (NESTED_EXPAND items) (NESTED_EXPAND items)"));
    }

    public void testDropAfterForkOfExpansionsIsConsistent() {
        assertConsistent(nestedAnalyzer().query("FROM ne | FORK (NESTED_EXPAND items) (NESTED_EXPAND items) | DROP id"));
    }

    public void testExpansionInSubqueryIsConsistent() {
        assertConsistentOnceAligned(nestedAnalyzer().query("FROM ne, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku)"));
    }

    public void testExpansionInSubqueryWithoutKeepIsConsistent() {
        assertConsistentOnceAligned(nestedAnalyzer().query("FROM ne, (FROM ne | NESTED_EXPAND items)"));
    }

    public void testExpansionInSubqueryNextToIndexWithoutNestedIsConsistent() {
        assertConsistentOnceAligned(nestedAnalyzer().query("FROM ne_orders, (FROM ne | NESTED_EXPAND items)"));
    }

    public void testExpansionInTwoSubqueriesIsConsistent() {
        assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM (FROM ne | NESTED_EXPAND items), (FROM ne | WHERE id == \"1\" | NESTED_EXPAND items)")
        );
    }

    public void testRenameBeforeExpansionInSubqueryIsConsistent() {
        assertConsistentOnceAligned(
            nestedAnalyzer().query("FROM ne, (FROM ne | RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku)")
        );
    }

    /** The rows of a merge come from its branches, so the children of a collection after one are those of the branches. */
    public void testExpansionAfterAMerge() {
        for (String query : List.of(
            "FROM ne, (FROM ne | WHERE id == \"1\") | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL x = id | WHERE x != \"3\""
                + " | NESTED_EXPAND items | KEEP x, items.sku"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD));
        }
    }

    /** A branch without the collection has no objects to expand, so its rows have null children. */
    public void testExpansionAfterAMergeWithABranchWithoutTheCollection() {
        LogicalPlan plan = nestedAnalyzer().query("FROM ne, (FROM ne_orders) | NESTED_EXPAND items | KEEP id, items.sku, items.qty");
        assertThat(names(plan.output()), contains("id", "items.sku", "items.qty"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD, DataType.LONG));
    }

    /** The children are those of every branch, each with the type all the branches that have it agree on. */
    public void testExpansionAfterAMergeHasTheChildrenOfEveryBranch() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne, (FROM ne_attrs) | NESTED_EXPAND items | KEEP items.sku, items.attrs.score, items.attrs.label"
        );
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.LONG, DataType.KEYWORD));
    }

    /** A child whose types differ across the branches is unsupported, as such a column of a merge is: using it is an error. */
    public void testExpansionAfterAMergeOfChildrenOfDifferentTypes() {
        nestedAnalyzer().error(
            "FROM ne, (FROM ne_qty_keyword) | NESTED_EXPAND items | WHERE items.qty IS NOT NULL | KEEP id",
            containsString("Column [items.qty] has conflicting data types in subqueries: [long, keyword]")
        );
        LogicalPlan plan = nestedAnalyzer().query("FROM ne, (FROM ne_qty_keyword) | NESTED_EXPAND items | KEEP items.sku, items.qty");
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.UNSUPPORTED));
    }

    /** Subqueries give a child the common type of its types, as they give a column, whichever branch comes first. */
    public void testExpansionAfterSubqueriesGivesAChildTheCommonType() {
        for (String query : List.of(
            "FROM ne_dates_millis, (FROM ne_dates_nanos) | NESTED_EXPAND items | KEEP ts, items.ts",
            "FROM ne_dates_nanos, (FROM ne_dates_millis) | NESTED_EXPAND items | KEEP ts, items.ts",
            "FROM ne_dates, (FROM ne_dates_millis) | NESTED_EXPAND items | KEEP ts, items.ts",
            "FROM ne_dates_nanos, (FROM ne_dates_millis | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP ts, items)"
                + " | NESTED_EXPAND items | KEEP ts, items.ts"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, types(plan.output()), contains(DataType.DATE_NANOS, DataType.DATE_NANOS));
        }
        for (String query : List.of(
            "FROM ne_counter, (FROM ne) | NESTED_EXPAND items | KEEP items.qty",
            "FROM ne, (FROM ne_counter) | NESTED_EXPAND items | KEEP items.qty",
            "FROM ne_counter, (FROM ne_counter) | NESTED_EXPAND items | KEEP items.qty",
            "FROM ne_counter, (FROM ne_orders) | NESTED_EXPAND items | KEEP items.qty",
            "FROM ne_counter, (FROM ne_counter) | EVAL x = NESTED_ANY(items.qty + 1 > 1) | NESTED_EXPAND items | KEEP items.qty"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, types(plan.output()), contains(DataType.LONG));
        }
    }

    /** The branches of a {@code FORK} give a counter child as it is, as they give a counter column. */
    public void testExpansionAfterAForkKeepsACounter() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_counter | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP items.qty"
        );
        assertThat(types(plan.output()), contains(DataType.COUNTER_LONG));
    }

    /** Each expansion is looked up once: a lookup that starts over for each one below it doubles with each, and 30 never end. */
    public void testManyExpansionsAfterAMerge() {
        List<IndexFieldCapabilities> fields = new ArrayList<>(List.of(field("id", "keyword")));
        StringBuilder query = new StringBuilder("FROM ne_wide | FORK (WHERE id == \"1\") (WHERE id == \"2\")");
        for (int i = 0; i < 30; i++) {
            fields.add(field("n" + i, "nested"));
            fields.add(field("n" + i + ".v", "keyword"));
            query.append(" | NESTED_EXPAND n").append(i);
        }
        LogicalPlan plan = nestedAnalyzer().addIndex(
            "ne_wide",
            resolution("ne_wide", index("ne_wide", IndexMode.STANDARD, fields.toArray(IndexFieldCapabilities[]::new)))
        ).query(query.toString());
        assertThat(names(plan.output()), hasItems("n0.v", "n29.v"));
    }

    /** A {@code FORK} rejects a child its branches give different types, as it rejects a column of different types. */
    public void testExpansionAfterAForkOfChildrenOfDifferentTypes() {
        nestedAnalyzer().error(
            "FROM ne_two | FORK (EVAL items = events) (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id",
            containsString("Column [items.v] has conflicting data types in FORK branches: [LONG] and [KEYWORD]")
        );
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_dates | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP items.ts"
        );
        assertThat(types(plan.output()), contains(DataType.DATE_NANOS));
    }

    /** A branch of groups has no objects whichever branch it is, so the order of the branches does not decide the expansion. */
    public void testExpansionAfterAMergeWithABranchOfGroupsInAnyOrder() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (STATS c = COUNT(*)) | NESTED_EXPAND items | KEEP id, items.sku, c",
            "FROM ne | FORK (STATS c = COUNT(*)) (WHERE id == \"1\") | NESTED_EXPAND items | KEEP id, items.sku, c"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, names(plan.output()), contains("id", "items.sku", "c"));
        }
    }

    /** The rows of the branches are read before the merge, so a STATS of the merged rows leaves no collection. */
    public void testExpansionAfterAMergeAndAnAggregateIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            containsString("Unknown column [items]")
        );
    }

    /**
     * A nested field beside a field of an unsupported type and of its name is an unsupported column of nulls that a query can read,
     * whichever comes first, also after a {@code FORK}: neither holds a value, as a list of structs beside a map does.
     */
    public void testUnionOfANestedFieldAndAnUnsupportedFieldIsAnUnsupportedColumn() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_range",
            resolution("ne_range", index("ne_range", IndexMode.STANDARD, field("items", "ip_range")))
        );
        for (String nested : List.of("FROM ne | KEEP items", "FROM ne | FORK (WHERE true) (WHERE true) | KEEP items")) {
            for (String query : List.of(
                "FROM (" + nested + "), (FROM ne_range | KEEP items) | WHERE items IS NULL",
                "FROM (FROM ne_range | KEEP items), (" + nested + ") | WHERE items IS NULL"
            )) {
                Attribute items = analyzer.query(query).output().getFirst();
                assertThat(query, items.dataType(), equalTo(DataType.UNSUPPORTED));
                assertThat(query, items.getClass(), equalTo(ReferenceAttribute.class));
            }
        }
    }

    /**
     * A nested field beside a field whose types conflict across indices keeps the conflict, whichever comes first: the merged column
     * is the field's, so it reports the indices' types and reading it asks for a cast, as without the nested field. Beside an inner
     * union whose branches conflict, reading the column fails too.
     */
    public void testUnionOfANestedFieldAndAConflictingColumnKeepsTheConflict() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_mixed",
            resolution(
                "ne_mixed",
                index("ne_mixed_long", IndexMode.STANDARD, field("items", "long")),
                index("ne_mixed_keyword", IndexMode.STANDARD, field("items", "keyword"))
            )
        )
            .addIndex("ne_long", resolution("ne_long", index("ne_long", IndexMode.STANDARD, field("items", "long"))))
            .addIndex("ne_keyword", resolution("ne_keyword", index("ne_keyword", IndexMode.STANDARD, field("items", "keyword"))));
        String alone = "FROM ne_mixed | KEEP items";
        Attribute conflict = analyzer.query(alone).output().getFirst();
        for (boolean nestedFirst : new boolean[] { true, false }) {
            String query = union(nestedFirst, "(FROM ne_mixed | KEEP items)");
            Attribute items = analyzer.query(query).output().getFirst();
            assertThat(query, items.getClass(), equalTo(conflict.getClass()));
            assertThat(query, ((FieldAttribute) items).field(), equalTo(((FieldAttribute) conflict).field()));
            assertThat(query, readError(analyzer, query), equalTo(readError(analyzer, alone)));

            String innerUnion = union(nestedFirst, "(FROM (FROM ne_long | KEEP items), (FROM ne_keyword | KEEP items) | LIMIT 10)");
            assertThat(
                innerUnion,
                readError(analyzer, innerUnion),
                containsString("Column [items] has conflicting data types in subqueries")
            );
        }
    }

    private static String union(boolean nestedFirst, String conflicting) {
        String nested = "(FROM ne | KEEP items)";
        return "FROM " + (nestedFirst ? nested + ", " + conflicting : conflicting + ", " + nested) + " | KEEP items";
    }

    /** The error of reading {@code items} after {@code query}, without the positions, which differ between queries. */
    private static String readError(TestAnalyzer analyzer, String query) {
        return analyzer.error(query + " | WHERE items IS NULL", containsString("[items]")).replaceAll("\\d+:\\d+", "");
    }

    /**
     * A nested field beside a value of its name is a column of conflicting types, between the value and an unsupported column, as the
     * nested field holds no value; so no cast to the value's type is suggested. A branch without the column takes the value's type.
     */
    public void testUnionOfANestedFieldAndAValueConflictsAsAnUnsupportedColumn() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_long",
            resolution("ne_long", index("ne_long", IndexMode.STANDARD, field("items", "long")))
        );
        for (String query : List.of(
            "FROM ne, (FROM ne_long | KEEP items) | KEEP items",
            "FROM (FROM ne_long | KEEP items), (FROM ne | KEEP items) | KEEP items",
            "FROM ne, (FROM ne_long | KEEP items), (FROM ne_orders | KEEP id) | KEEP items"
        )) {
            Attribute items = analyzer.query(query).output().getFirst();
            assertThat(query, items, instanceOf(UnsupportedAttribute.class));
            List<String> originalTypes = ((UnsupportedAttribute) items).originalTypes();
            assertThat(query, originalTypes, hasItems("unsupported", "long"));
            assertThat(query, originalTypes, not(hasItem("nested")));
            assertThat(query, DataType.suggestedCastOfTypeNames(originalTypes), nullValue());
        }
    }

    public void testMatchOnKeywordExpandedChildIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id");
    }

    public void testMatchPhraseOnKeywordExpandedChildIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE MATCH_PHRASE(items.sku, \"a\") | KEEP id");
    }

    public void testMatchOperatorOnKeywordExpandedChildIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE items.sku : \"a\" | KEEP id");
    }

    public void testMatchOnRenamedExpandedChildIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | RENAME items.sku AS s | WHERE MATCH(s, \"a\") | KEEP id");
    }

    public void testMatchOnTextExpandedChildIsAcceptedWhateverAnalyzerTheIndicesReport() {
        nestedAnalyzer().query("FROM ne_text | NESTED_EXPAND items | WHERE MATCH(items.note, \"a\") | KEEP id");
        nestedAnalyzer().query("FROM ne_text | NESTED_EXPAND items | WHERE MATCH(items.legacy, \"a\") | KEEP id");
    }

    public void testMatchOnNumericExpandedChildIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE MATCH(items.qty, 1) | KEEP id");
    }

    public void testMatchOnExpandedChildInADisjunctionIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") OR NOT MATCH(id, \"b\") | KEEP id");
    }

    public void testMatchOnExpandedChildAfterAnotherCommandBeforeTheExpansionsWhereIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | EVAL a = 1 | SORT id | WHERE MATCH(items.sku, \"a\") | KEEP id");
    }

    public void testMatchOnTheFieldsOfTheNearestExpansionIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | NESTED_EXPAND events | WHERE MATCH(events.start, 1) | KEEP id");
    }

    public void testMatchOnExpandedChildAfterALookupJoinIsAccepted() {
        nestedAnalyzer().query("FROM ne | NESTED_EXPAND items | LOOKUP JOIN ne_lookup ON id | WHERE MATCH(items.sku, \"a\") | KEEP id");
    }

    public void testMatchOnDateAndDateNanosChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_dates | NESTED_EXPAND items | WHERE MATCH(items.ts, \"2020-01-01\") | KEEP id",
            containsString("[MATCH] function cannot search [items.ts]: only a field mapped as one type can be searched")
        );
    }

    public void testMatchOnRenamedDateAndDateNanosChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_dates | NESTED_EXPAND items | RENAME items.ts AS t | WHERE MATCH(t, \"2020-01-01\") | KEEP id",
            containsString("[MATCH] function cannot search [t]: only a field mapped as one type can be searched")
        );
    }

    public void testMatchOnDateChildOfASingleIndexIsAccepted() {
        nestedAnalyzer().query("FROM ne_dates_millis | NESTED_EXPAND items | WHERE MATCH(items.ts, \"2020-01-01\") | KEEP id");
    }

    public void testMatchOnExpandedChildInAStatsFilterIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | STATS c = COUNT(*) WHERE MATCH(items.sku, \"a\")",
            containsString(
                "[MATCH] function cannot search [items.sku]: it is a field of an expanded nested field, searched outside a WHERE"
            )
        );
    }

    public void testMatchOnExpandedChildInAScoreIsRejected() {
        nestedAnalyzer().error(
            "FROM ne METADATA _score | NESTED_EXPAND items | EVAL s = SCORE(MATCH(items.sku, \"a\")) | KEEP id, s",
            containsString("outside a WHERE")
        );
    }

    public void testMatchOnAnExpressionOverAnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku::keyword, \"a\") | KEEP id",
            containsString("only a field of an expanded nested field itself can be searched")
        );
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE MATCH(TO_STRING(items.sku), \"a\") | KEEP id",
            containsString("only a field of an expanded nested field itself can be searched")
        );
    }

    public void testMatchOnExpandedChildAfterALimitIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | LIMIT 10 | WHERE MATCH(items.sku, \"a\") | KEEP id",
            containsString("[MATCH] function cannot be used after LIMIT")
        );
    }

    public void testMatchOnExpandedChildAfterAnMvExpandIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | MV_EXPAND items.qty | WHERE MATCH(items.sku, \"a\") OR items.qty == 1 | KEEP id",
            containsString("[MATCH] function cannot be used after MV_EXPAND")
        );
    }

    public void testMatchOnExpandedChildAfterAStatsIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | STATS c = COUNT(*) BY items.sku | WHERE MATCH(items.sku, \"a\")",
            containsString("[MATCH] function cannot be used after STATS")
        );
    }

    public void testQueryStringOnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE QSTR(\"items.sku:a\") | KEEP id",
            containsString("[QSTR] function cannot be used after NESTED_EXPAND")
        );
    }

    public void testKqlOnExpandedChildIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE KQL(\"items.sku:a\") | KEEP id",
            containsString("[KQL] function cannot be used after NESTED_EXPAND")
        );
    }

    public void testMatchOnParentFieldAroundExpansionIsAccepted() {
        nestedAnalyzer().statement("FROM ne | WHERE MATCH(id, \"1\") | NESTED_EXPAND items | KEEP id, items.sku");
        nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items | WHERE MATCH(id, \"1\") | KEEP id, items.sku");
    }

    public void testObjectInOneIndexAndLeafInAnotherIsNotAConflict() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne_objleaf | NESTED_EXPAND items | WHERE items.code == \"x\" | KEEP items.code, items.code.label"
        );
        assertThat(names(plan.output()), contains("items.code", "items.code.label"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD));
    }

    public void testWithoutNestedExpandChildrenAreUnknown() {
        nestedAnalyzer().error("FROM ne | KEEP items.sku", startsWith("1:16: Unknown column [items.sku]"));
    }

    public void testMappedChildBeforeExpansionIsUnknown() {
        nestedAnalyzer().error("FROM ne | WHERE items.sku == \"a\" | NESTED_EXPAND items", startsWith("1:17: Unknown column [items.sku]"));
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
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND items.sku", equalTo("1:25: Unknown column [items.sku], did you mean [items]?"));
    }

    public void testOneNestingLevel() {
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND items.parts", equalTo("1:25: NESTED_EXPAND supports one nesting level"));
    }

    /** A second collection keeps its private schema after the first expands, so it can be expanded in turn. */
    public void testSiblingCollection() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items | NESTED_EXPAND events");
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

    public void testCollectionABranchAlreadyExpandedAfterAMerge() {
        String query = "FROM ne | FORK (NESTED_EXPAND items | KEEP id, items) (WHERE id == \"2\" | KEEP id, items) | NESTED_EXPAND items";
        nestedAnalyzer().error(
            query,
            equalTo(
                "1:"
                    + (query.lastIndexOf("items") + 1)
                    + ": NESTED_EXPAND cannot read [items]: in a branch of the FORK or subquery it is not a nested field of that branch's"
                    + " index rows"
            )
        );
    }

    public void testSameCollectionTwiceAfterAMerge() {
        nestedAnalyzer().error(
            "FROM ne, (FROM ne) | NESTED_EXPAND items | NESTED_EXPAND items",
            equalTo("1:58: NESTED_EXPAND requires a mapped nested field, not [items]")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | NESTED_EXPAND items",
            equalTo("1:90: NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    /** The lookup index's documents are not the rows being read, so the collection it brings has no children for them. */
    public void testCollectionOfALookupIndex() {
        nestedAnalyzer().error(
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items",
            equalTo(
                "1:62: NESTED_EXPAND cannot read [items] from a LOOKUP JOIN index; that index's documents are not the rows being read, "
                    + "so it cannot follow [LOOKUP JOIN ne_lookup ON id]"
            )
        );
    }

    public void testExpansionAfterAMergeOfABranchReadingALookupIndexIsRejected() {
        nestedAnalyzer().error(
            "FROM ne_orders | FORK (LOOKUP JOIN ne_lookup ON id) (WHERE true) | NESTED_EXPAND items",
            containsString(
                "NESTED_EXPAND cannot read [items] from a LOOKUP JOIN index; that index's documents are not the rows being read, "
                    + "so it cannot follow [LOOKUP JOIN ne_lookup ON id]"
            )
        );
    }

    public void testCollectionOfTheDrivingIndexAfterALookupJoin() {
        NestedExpand expand = expand(nestedAnalyzer().statement("FROM ne | LOOKUP JOIN ne_lookup_note ON id | NESTED_EXPAND items"));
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
            equalTo("1:42: NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    /** Each child's path comes from the first index, so another index nesting it elsewhere would read nulls there. */
    /**
     * An object is no type, so where one index nests {@code items.sub} and another maps it as an object, it is a nested object of
     * {@code items}, and the fields of the object are fields of the nested objects of {@code items}, as at the top level.
     */
    public void testAnObjectWhereAnotherIndexNestsIsExpandedAsFieldsOfTheCollection() {
        NestedExpand expand = expand(nestedAnalyzer().query("FROM ne_conflict | NESTED_EXPAND items"));
        assertThat(expand.paths(), hasItem("sub.v"));
        assertThat(expand.paths(), not(hasItem("sub")));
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

    public void testUndeclaredNameStillLoadsFromTheParentNextToARuntimeField() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne_rt | NESTED_EXPAND items | EVAL u = items.undeclared, c = items.calc | KEEP id, u, c"
        );
        assertThat(names(expand(plan).expanded()), contains("items.sku"));
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relations::add);
        assertThat(names(relations.getFirst().output()), hasItems("items.undeclared", "items.calc"));
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherDoesNotStopAnExpansionThatDoesNotUseIt() {
        for (String index : List.of("ne_rt_mix", "ne_rt_types")) {
            LogicalPlan plan = nestedAnalyzer().query("FROM " + index + " | NESTED_EXPAND items | KEEP id");
            assertThat(index, names(plan.output()), contains("id"));
        }
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsKeptAsUnsupported() {
        for (String index : List.of("ne_rt_mix", "ne_rt_types")) {
            LogicalPlan plan = nestedAnalyzer().query("FROM " + index + " | NESTED_EXPAND items | KEEP id, items.calc");
            assertThat(index, names(plan.output()), contains("id", "items.calc"));
            assertThat(index, types(plan.output()), contains(DataType.KEYWORD, DataType.UNSUPPORTED));
        }
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsUnsupportedThroughARenamedCollection() {
        for (String index : List.of("ne_rt_mix", "ne_rt_types")) {
            LogicalPlan plan = nestedAnalyzer().query("FROM " + index + " | RENAME items AS o | NESTED_EXPAND o | KEEP id, o.calc");
            assertThat(index, names(plan.output()), contains("id", "o.calc"));
            assertThat(index, types(plan.output()), contains(DataType.KEYWORD, DataType.UNSUPPORTED));
        }
    }

    public void testRuntimeFieldInOneIndexAndChildInAnotherIsAnErrorWhenUsed() {
        for (String query : List.of(
            "FROM ne_rt_mix | NESTED_EXPAND items | WHERE items.calc > 1 | KEEP id",
            "FROM ne_rt_types | NESTED_EXPAND items | EVAL s = TO_STRING(items.calc) | KEEP s"
        )) {
            nestedAnalyzer().error(
                query,
                containsString(
                    "NESTED_EXPAND cannot read [items.calc]: it is a runtime field in some indices and a field of nested [items] in others"
                )
            );
        }
    }

    /** Which documents own a child is a property of the indices, so renaming or dropping a column does not change it. */
    public void testRuntimeFieldRenamedOrDroppedBeforeTheExpansionLeavesTheNameToTheChild() {
        for (String query : List.of(
            "FROM ne_rt_mix | RENAME items.calc AS saved | NESTED_EXPAND items | KEEP id, saved, items.calc",
            "FROM ne_rt_mix | DROP items.calc | NESTED_EXPAND items | KEEP id, items.calc"
        )) {
            LogicalPlan plan = nestedAnalyzer().query(query);
            assertThat(query, names(expand(plan).expanded()), hasItem("items.calc"));
            assertThat(query, types(plan.output()).getLast(), equalTo(DataType.LONG));
        }
    }

    public void testLookupJoinColumnNamedLikeARuntimeFieldLeavesTheNameToTheChild() {
        LogicalPlan plan = nestedAnalyzer().query(
            "FROM ne_rt_mix | LOOKUP JOIN ne_lookup_rt ON id | NESTED_EXPAND items | KEEP id, items.calc"
        );
        assertThat(types(plan.output()).getLast(), equalTo(DataType.LONG));
    }

    public void testNodeWithoutTheNestedTypeIsRejected() {
        nestedAnalyzer().minimumTransportVersion(
            TransportVersionUtils.randomVersionNotSupporting(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE)
        ).error("FROM ne | NESTED_EXPAND items", equalTo("1:25: NESTED_EXPAND requires all nodes to support the nested type"));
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
        return nestedAnalyzer(minimumVersionAtLeast(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE));
    }

    /** An analyzer over the indices this class describes. */
    public static TestAnalyzer nestedAnalyzer(TransportVersion minimumVersion) {
        return EsqlTestUtils.analyzer()
            .addIndex("ne", resolution("ne", nestedIndex()))
            .addIndex("ne_orders", resolution("ne_orders", index("ne_orders", IndexMode.STANDARD, field("id", "keyword"))))
            .addIndex(
                "ne_qty_keyword",
                resolution(
                    "ne_qty_keyword",
                    index(
                        "ne_qty_keyword",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.qty", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_counter",
                resolution(
                    "ne_counter",
                    index(
                        "ne_counter",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        new IndexFieldCapabilitiesBuilder("items.qty", "long").metricType(TimeSeriesParams.MetricType.COUNTER).build()
                    )
                )
            )
            .addIndex(
                "ne_two",
                resolution(
                    "ne_two",
                    index(
                        "ne_two",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.v", "long"),
                        field("events", "nested"),
                        field("events.v", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_attrs",
                resolution(
                    "ne_attrs",
                    index(
                        "ne_attrs",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.attrs", "object"),
                        field("items.attrs.score", "long"),
                        field("items.attrs.label", "keyword")
                    )
                )
            )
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
                "ne_types_object",
                resolution(
                    "ne_types_object",
                    typesIndex("ne_types_a", "integer", "short"),
                    typesIndex("ne_types_b", "keyword", "integer"),
                    index(
                        "ne_types_c",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.v", "object"),
                        field("items.v.label", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_raw",
                resolution(
                    "ne_raw",
                    index(
                        "ne_raw_keyword",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.sku.raw", "keyword")
                    ),
                    index(
                        "ne_raw_text",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.sku.raw", "text")
                    )
                )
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
            .addIndex("ne_text", resolution("ne_text", textIndex()))
            .addIndex("ne_dates", resolution("ne_dates", datesIndex("ne_dates_a", "date"), datesIndex("ne_dates_b", "date_nanos")))
            .addIndex(
                "ne_dates_nested",
                resolution(
                    "ne_dates_nested",
                    datesInAnObjectIndex("ne_dates_nested_a", "date"),
                    datesInAnObjectIndex("ne_dates_nested_b", "date_nanos"),
                    index(
                        "ne_dates_nested_c",
                        IndexMode.STANDARD,
                        field("items", "nested"),
                        field("items.sub", "nested"),
                        field("items.sub.w", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_dates_role",
                resolution(
                    "ne_dates_role",
                    datesInAnObjectIndex("ne_dates_role_a", "date"),
                    datesInAnObjectIndex("ne_dates_role_b", "date_nanos"),
                    index(
                        "ne_dates_role_c",
                        IndexMode.STANDARD,
                        field("items", "object"),
                        field("items.sub", "nested"),
                        field("items.sub.v", "keyword")
                    )
                )
            )
            .addIndex("ne_dates_millis", resolution("ne_dates_millis", datesIndex("ne_dates_millis", "date")))
            .addIndex("ne_dates_nanos", resolution("ne_dates_nanos", datesIndex("ne_dates_nanos", "date_nanos")))
            .addIndex(
                "ne_dates_keyword",
                resolution("ne_dates_keyword", datesIndex("ne_dates_keyword_a", "date"), datesIndex("ne_dates_keyword_b", "keyword"))
            )
            .addIndex(
                "ne_dates_three",
                resolution(
                    "ne_dates_three",
                    datesIndex("ne_dates_three_a", "date"),
                    datesIndex("ne_dates_three_b", "date_nanos"),
                    datesIndex("ne_dates_three_c", "keyword")
                )
            )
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

    private static FieldCapabilitiesIndexResponse textIndex() {
        return index(
            "ne_text",
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            new IndexFieldCapabilitiesBuilder("items.note", "text").indexAnalyzer("standard")
                .indexAnalyzerPositionIncrementGap(100)
                .build(),
            field("items.legacy", "text"),
            new IndexFieldCapabilitiesBuilder("items.gapped", "text").indexAnalyzer("standard")
                .indexAnalyzerPositionIncrementGap(7)
                .build(),
            new IndexFieldCapabilitiesBuilder("items.title", "text").indexAnalyzer("english").indexAnalyzerPositionIncrementGap(50).build()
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

    private static FieldCapabilitiesIndexResponse datesIndex(String name, String tsType) {
        return index(
            name,
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("ts", tsType),
            field("items", "nested"),
            field("items.ts", tsType),
            field("items.ts.raw", "keyword"),
            field("items.ts.alt", tsType),
            field("items.obj", "object"),
            field("items.obj.ts", tsType)
        );
    }

    private static FieldCapabilitiesIndexResponse datesInAnObjectIndex(String name, String tsType) {
        return index(
            name,
            IndexMode.STANDARD,
            field("items", "nested"),
            field("items.sub", "object"),
            field("items.sub.ts", tsType),
            field("items.sub.v", "keyword"),
            field("items.sub.v.ts", tsType)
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

    static IndexResolution resolution(String pattern, FieldCapabilitiesIndexResponse... indices) {
        return mergedResolution(pattern, FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build());
    }

    static FieldCapabilitiesIndexResponse index(String name, IndexMode mode, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(name, name, byName, true, mode, 1, 0, 1L, 1L, null);
    }

    static IndexFieldCapabilities field(String name, String type) {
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

    static void assertConsistent(LogicalPlan plan) {
        Failures failures = new Failures();
        plan.forEachDown(node -> PlanConsistencyChecker.checkPlan(node, failures));
        assertThat(failures.failures(), is(empty()));
    }

    /**
     * The optimizer aligns a union's branches with its output, so the analyzed plan is checked once aligned. The alignment fills a
     * column a branch lacks with nulls, so a nested scope column left in the union's output is checked for separately.
     */
    static void assertConsistentOnceAligned(LogicalPlan plan) {
        plan.forEachDown(node -> assertThat(names(node.output()), everyItem(not(startsWith("$$")))));
        assertConsistent(plan.transformUp(MergePlan.class, MergeBranchAlignment::alignBranches));
    }

    private static NestedExpand expand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    private static EsField expandedField(LogicalPlan plan, String name) {
        List<Attribute> expanded = expand(plan).expanded();
        return ((FieldAttribute) expanded.get(names(expanded).indexOf(name))).field();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }

}
