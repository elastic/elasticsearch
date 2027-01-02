/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.CollectionColumnBoundary;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateNanos;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.resolution;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * The parent of a nested object is an ordinary column of an internal nested type, found when the mapping is read. It holds no
 * value yet: reading it is an error, and the result shows it as an unsupported column of nulls, as it does an unsupported field.
 * Ordinary column resolution carries it through {@code EVAL}, {@code RENAME} and {@code KEEP}, and {@code NESTED_EXPAND} and
 * {@code NESTED_ANY} find the collection by the current name of the column.
 */
public class AnalyzerNestedParentColumnTests extends AnalyzerTestCase {
    private static final String COLUMN_ERROR = "] is a nested collection [";
    private static final List<String> MODES = List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ");

    public AnalyzerNestedParentColumnTests(VersionMode versionMode) {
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

    public void testTheMappingGivesTheParentAColumnOfTheNestedType() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items");
        EsRelation relation = onlyRelation(plan);
        FieldAttribute parent = (FieldAttribute) relation.output().stream().filter(a -> a.name().equals("items")).findFirst().orElseThrow();
        assertThat(parent.dataType(), equalTo(DataType.NESTED));
        assertThat(parent.synthetic(), is(false));
    }

    public void testTheChildrenOfTheParentAreNoColumnsOfTheIndex() {
        EsRelation relation = onlyRelation(nestedAnalyzer().statement("FROM ne | NESTED_EXPAND items"));
        List<String> columns = relation.output().stream().filter(a -> a.synthetic() == false).map(Attribute::name).toList();
        assertThat(columns, hasItem("items"));
        assertThat(columns.stream().filter(name -> name.startsWith("items.")).toList(), is(empty()));
    }

    public void testNoColumnCarriesTheChildrenOfItsCollectionAfterAnalysis() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | KEEP id, o",
            "FROM ne | RENAME items AS p | EVAL o = p | KEEP id, o",
            "FROM ne | EVAL o = items | NESTED_EXPAND items",
            "FROM ne | WHERE NESTED_ANY(items.qty > 1)"
        )) {
            LogicalPlan plan = nestedAnalyzerWithoutValues().statement(query);
            List<Attribute> carrying = new ArrayList<>();
            plan.forEachDown(p -> {
                p.output().stream().filter(AnalyzerNestedParentColumnTests::carriesChildren).forEach(carrying::add);
                p.forEachExpression(Attribute.class, a -> {
                    if (carriesChildren(a)) {
                        carrying.add(a);
                    }
                });
            });
            assertThat(query, carrying, is(empty()));
            assertThat(query, mappedParent(plan).dataType(), equalTo(DataType.NESTED));
        }
    }

    public void testTheParentAndItsCopiesAreInTheOutputWhereEveryNodeReadsTheirValue() {
        for (String mode : MODES) {
            for (var query : Map.of(
                "FROM ne | KEEP id, items",
                List.of("id", "items"),
                "FROM ne | EVAL o = items | KEEP id, o",
                List.of("id", "o"),
                "FROM ne | RENAME items AS p | EVAL o = p | KEEP id, p, o",
                List.of("id", "p", "o"),
                "FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP id, items",
                List.of("id", "items"),
                "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, items",
                List.of("id", "items")
            ).entrySet()) {
                LogicalPlan plan = nestedAnalyzerWithValues().statement(mode + query.getKey());
                assertThat(mode + query.getKey(), names(plan), equalTo(query.getValue()));
                assertThat(mode + query.getKey(), types(plan).subList(1, types(plan).size()), everyItem(equalTo(DataType.NESTED)));
            }
        }
    }

    public void testAnExpandedParentKeepsTheWholeArrayOfItsRow() {
        for (var query : Map.of(
            "FROM ne | NESTED_EXPAND items | KEEP id, items",
            List.of("id", "items"),
            "FROM ne | NESTED_EXPAND items | KEEP i*",
            List.of("id", "items", "items.loc", "items.qty", "items.sku"),
            "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, o",
            List.of("id", "o")
        ).entrySet()) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query.getKey());
            assertThat(query.getKey(), names(plan), equalTo(query.getValue()));
            assertThat(query.getKey(), columnsOfNulls(plan), is(empty()));
            assertThat(query.getKey(), ((NestedEsField) mappedParent(plan).field()).childFields().keySet(), hasItems("qty", "sku"));
        }
    }

    public void testAQueryWithoutAKeepReturnsEveryNestedParent() {
        LogicalPlan withValues = nestedAnalyzerWithValues().statement("FROM ne");
        assertThat(names(withValues), hasItems("items", "events"));
        assertThat(columnsOfNulls(withValues), is(empty()));
        assertThat(columnsOfNulls(nestedAnalyzerWithoutValues().statement("FROM ne")), hasItems("items", "events"));
    }

    /** Each branch reads the value of its own rows, so the merged column holds it where every branch gives the same nested fields. */
    public void testTheCollectionOfAMergeHoldsAValueWhereEveryBranchHasTheSameNestedFields() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP id, items",
            "FROM (FROM ne), (FROM ne) | KEEP id, items",
            "FROM (FROM ne | WHERE id == \"1\"), (FROM ne | WHERE id == \"2\") | KEEP id, items"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            assertThat(query, names(plan), equalTo(List.of("id", "items")));
            assertThat(query, types(plan), equalTo(List.of(DataType.KEYWORD, DataType.NESTED)));
            assertThat(query, columnsOfNulls(plan), is(empty()));
        }
    }

    /** A branch without the column fills it with nulls, which take the nested fields of the other branches. */
    public void testTheCollectionOfAMergeHoldsAValueBesideABranchWithoutIt() {
        String query = "FROM (FROM ne | KEEP id, items), (FROM ne_orders) | KEEP id, items";
        LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
        assertThat(names(plan), equalTo(List.of("id", "items")));
        assertThat(columnsOfNulls(plan), is(empty()));
    }

    public void testACopyOfTheCollectionOfAMergeHoldsItsValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL o = items | KEEP id, o",
            "FROM (FROM ne), (FROM ne) | RENAME items AS o | KEEP id, o"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            assertThat(query, names(plan), equalTo(List.of("id", "o")));
            assertThat(query, columnsOfNulls(plan), is(empty()));
        }
    }

    /** Each branch reads the value of its own rows, so the merged column holds it where the branches give different nested fields. */
    public void testTheCollectionOfAMergeWhoseBranchesHaveDifferentNestedFieldsHoldsAValue() {
        for (String query : List.of(
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | KEEP id, items",
            "FROM ne | FORK (EVAL o = items | KEEP id, o) (EVAL o = events | KEEP id, o) | KEEP id, o"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            assertThat(query, types(plan), equalTo(List.of(DataType.KEYWORD, DataType.NESTED)));
            assertThat(query, columnsOfNulls(plan), is(empty()));
        }
    }

    public void testTheCollectionOfAMergeCarriesTheChildrenOfEveryBranch() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement(
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | KEEP id, items"
        );
        assertThat(carriedChildTypes(plan, "items"), hasEntry("qty", DataType.LONG));
        assertThat(carriedChildTypes(plan, "items"), hasEntry("sku", DataType.KEYWORD));
        assertThat(carriedChildTypes(plan, "items"), hasEntry("attrs.score", DataType.LONG));
        assertThat(carriedChildTypes(plan, "items"), hasEntry("attrs.label", DataType.KEYWORD));
    }

    /** A child the branches give types with no common type is unsupported in the merged column, so no row holds it. */
    public void testAChildOfDifferentTypesInTheBranchesOfAMergeIsUnsupported() {
        for (String query : List.of(
            "FROM (FROM ne | KEEP id, items), (FROM ne_qty_keyword | KEEP id, items) | KEEP id, items",
            "FROM (FROM ne | KEEP id, items), (FROM ne_qty_keyword | KEEP id, items) | EVAL o = items | KEEP id, o"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            String column = names(plan).getLast();
            assertThat(query, columnsOfNulls(plan), is(empty()));
            assertThat(query, carriedChildTypes(plan, column), hasEntry("qty", DataType.UNSUPPORTED));
            assertThat(query, carriedChildTypes(plan, column), hasEntry("sku", DataType.KEYWORD));
        }
    }

    /**
     * A child the branches map as {@code date} and {@code date_nanos} has their common type, as a column of subqueries has, and the
     * branch that maps it as {@code date} reads it through the conversion.
     */
    public void testAChildOfDateAndDateNanosInTheBranchesOfSubqueriesIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement(
            "FROM (FROM ne_ts_millis | KEEP id, items), (FROM ne_ts_nanos | KEEP id, items) | KEEP id, items"
        );
        assertThat(columnsOfNulls(plan), is(empty()));
        assertThat(carriedChildTypes(plan, "items"), equalTo(Map.of("ts", DataType.DATE_NANOS)));
        assertThat(readChild(plan, "ne_ts_millis", "ts"), instanceOf(CompactMultiTypeEsField.class));
        CompactMultiTypeEsField conversion = (CompactMultiTypeEsField) readChild(plan, "ne_ts_millis", "ts");
        assertThat(conversion.getConversionExpressionForType(DataType.DATETIME), instanceOf(ToDateNanos.class));
        assertThat(readChild(plan, "ne_ts_nanos", "ts"), not(instanceOf(UnionTypeEsField.class)));
        assertThat(readChild(plan, "ne_ts_nanos", "ts").getDataType(), is(DataType.DATE_NANOS));
    }

    /** The indices of one {@code FROM} that map a child as {@code date} and {@code date_nanos} read it through the conversion too. */
    public void testAChildOfDateAndDateNanosInTheIndicesOfOneFromIsReadAsDateNanos() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement("FROM ne_ts | KEEP id, items");
        assertThat(carriedChildTypes(plan, "items"), equalTo(Map.of("ts", DataType.DATE_NANOS)));
        assertThat(readChild(plan, "ne_ts", "ts"), instanceOf(UnionTypeEsField.class));
        assertThat(readChild(plan, "ne_ts", "ts").getDataType(), is(DataType.DATE_NANOS));
    }

    /** A {@code FORK} gives a child no common type, as it gives a column none. */
    public void testAChildOfDateAndDateNanosInTheBranchesOfAForkIsRejected() {
        nestedAnalyzerWithValues().error(
            "FROM ne_fork_dates | FORK (EVAL o = items | KEEP id, o) (EVAL o = events | KEEP id, o) | KEEP id, o",
            containsString("Column [o.ts] has conflicting data types in FORK branches: [DATE_NANOS] and [DATETIME]")
        );
    }

    /** Each branch writes the merged column's values with its schema, so the parent each branch reads carries the merged children. */
    public void testTheParentReadInEachBranchCarriesTheChildrenOfTheMerge() {
        for (String query : List.of(
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | KEEP id, items",
            "FROM (FROM ne | KEEP id, items), (FROM ne_qty_keyword | KEEP id, items) | EVAL o = items | KEEP id, o"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            Map<String, DataType> merged = carriedChildTypes(plan, names(plan).getLast());
            List<EsRelation> relations = new ArrayList<>();
            plan.forEachDown(EsRelation.class, relations::add);
            assertThat(query, relations, hasSize(2));
            for (EsRelation relation : relations) {
                assertThat(query, childTypes(CollectionColumnBoundary.column(relation.output(), "items")), equalTo(merged));
            }
        }
    }

    /** A value has one schema, so a column whose value also reaches a merge with other children carries those children too. */
    public void testAColumnThatFeedsAMergeCarriesTheChildrenOfTheMerge() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement(
            "FROM ne | FORK (EVAL o = items | KEEP id, items, o) (EVAL o = events | KEEP id, items, o) | KEEP id, items, o"
        );
        assertThat(columnsOfNulls(plan), is(empty()));
        assertThat(carriedChildTypes(plan, "o"), allOf(hasEntry("qty", DataType.LONG), hasEntry("start", DataType.LONG)));
        assertThat(carriedChildTypes(plan, "items"), equalTo(carriedChildTypes(plan, "o")));
    }

    /** A {@code FORK} rejects a child its branches give different types, as it rejects a column of different types. */
    public void testAChildOfDifferentTypesInTheBranchesOfAForkIsRejected() {
        nestedAnalyzerWithValues().error(
            "FROM ne_fork_clash | FORK (EVAL o = items | KEEP id, o) (EVAL o = events | KEEP id, o) | KEEP id, o",
            containsString("Column [o.qty] has conflicting data types in FORK branches: [KEYWORD] and [LONG]")
        );
    }

    public void testTheChildrenOfTheBranchesOfAForkThatAgreeOnTheirTypesAreMerged() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement(
            "FROM ne_fork_clash | FORK (EVAL o = events | KEEP id, o) (EVAL o = events | KEEP id, o) | KEEP id, o"
        );
        assertThat(carriedChildTypes(plan, "o"), equalTo(Map.of("qty", DataType.KEYWORD, "start", DataType.LONG)));
    }

    /** {@code load_all} adds a column to the output of a merge, which leaves the value of its other columns as it is. */
    public void testTheCollectionOfAMergeHoldsItsValueWithLoadAll() {
        for (String query : List.of(
            "FROM ne | WHERE NESTED_ANY(items.qty > 1) | FORK (WHERE id == \"1\") (WHERE id == \"2\")",
            "FROM (FROM ne | WHERE NESTED_ANY(items.qty > 1)), (FROM ne)"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement("SET unmapped_fields=\"load_all\"; " + query);
            assertThat(query, names(plan), hasItem("items"));
            assertThat(query, columnsOfNulls(plan), is(empty()));
            assertThat(query, carriedChildTypes(plan, "items"), hasEntry("qty", DataType.LONG));
        }
    }

    /** The branches of a {@code FORK} agree on a child where the subqueries below give it one type, whatever their branches map. */
    public void testAForkOfSubqueriesComparesTheMergedTypesOfAChild() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement(
            "FROM (FROM ne_fork_dates | EVAL a = items, b = events | KEEP id, a, b), "
                + "(FROM ne_fork_dates | EVAL a = events, b = events | KEEP id, a, b) "
                + "| FORK (EVAL o = a | KEEP id, o) (EVAL o = b | KEEP id, o) | KEEP id, o"
        );
        assertThat(columnsOfNulls(plan), is(empty()));
        assertThat(carriedChildTypes(plan, "o"), equalTo(Map.of("ts", DataType.DATE_NANOS)));
    }

    /** The first subquery gives both columns a {@code date}, but the merged type of {@code a} is {@code date_nanos}. */
    public void testAForkOfSubqueriesRejectsAChildWhoseMergedTypesDiffer() {
        nestedAnalyzerWithValues().error(
            "FROM (FROM ne_fork_dates | EVAL a = items, b = items | KEEP id, a, b), "
                + "(FROM ne_fork_dates | EVAL a = events, b = items | KEEP id, a, b) "
                + "| FORK (EVAL o = a | KEEP id, o) (EVAL o = b | KEEP id, o) | KEEP id, o",
            containsString("Column [o.ts] has conflicting data types in FORK branches")
        );
    }

    public void testTheCollectionOfAMergeWithABranchThatHoldsNoValueIsAColumnOfNulls() {
        String query = "FROM (FROM ne | KEEP id, items), (FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items) | KEEP id, items";
        assertThat(columnsOfNulls(nestedAnalyzerWithValues().statement(query)), equalTo(List.of("items")));
    }

    public void testTheCollectionOfALookupIndexIsAColumnOfNullsYet() {
        String query = "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items";
        LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
        assertThat(names(plan), equalTo(List.of("id", "items")));
        assertThat(columnsOfNulls(plan), equalTo(List.of("items")));
    }

    public void testTheCollectionOfAMergeIsAColumnOfNullsWhereANodeCannotReadItsValue() {
        for (String query : List.of(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP id, items",
            "FROM (FROM ne), (FROM ne) | KEEP id, items",
            "FROM (FROM ne | KEEP id, items), (FROM ne_attrs | KEEP id, items) | KEEP id, items"
        )) {
            assertThat(query, columnsOfNulls(nestedAnalyzerWithoutValues().statement(query)), equalTo(List.of("items")));
        }
    }

    /** The parent and its copies carry the path and type of each child the data node reads, and not the private schema. */
    public void testTheParentAndItsCopiesCarryTheChildrenTheDataNodeReads() {
        LogicalPlan plan = nestedAnalyzerWithValues().statement("FROM ne | EVAL o = items | KEEP id, o, items");
        List<IndexNestedAttribute> copies = new ArrayList<>();
        plan.forEachDown(p -> p.forEachExpression(IndexNestedAttribute.class, copies::add));
        assertThat(copies, not(empty()));
        List<NestedEsField> fields = new ArrayList<>(copies.stream().map(IndexNestedAttribute::field).toList());
        fields.add((NestedEsField) mappedParent(plan).field());
        for (NestedEsField field : fields) {
            assertThat(field.childFields().keySet(), hasItems("qty", "sku"));
        }
        assertThat(columnsOfNulls(plan), is(empty()));
    }

    public void testReadingACopyOfACopyNamesTheCollectionItCameFrom() {
        nestedAnalyzer().error(
            "FROM ne | RENAME items AS p | EVAL o = p | WHERE o IS NOT NULL",
            containsString("[o] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY")
        );
    }

    public void testTheParentIsAColumnOfNullsInTheOutput() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | NESTED_EXPAND items",
                "FROM ne | NESTED_EXPAND items | KEEP *",
                "FROM ne | WHERE NESTED_ANY(items, items.qty > 1) | KEEP *",
                "FROM ne | EVAL o = items | NESTED_EXPAND o",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP *"
            )) {
                assertThat(mode + query, columnsOfNulls(nestedAnalyzerWithoutValues().statement(mode + query)), hasItem("items"));
            }
            String renamed = mode + "FROM ne | RENAME items AS i | NESTED_EXPAND i | KEEP *";
            assertThat(renamed, columnsOfNulls(nestedAnalyzerWithoutValues().statement(renamed)), hasItem("i"));
        }
    }

    /**
     * The result shows a column that holds no value as the unsupported column a node that does not know the nested type gives, and
     * one that holds the nested objects of its row as a nested column.
     */
    public void testTheResultShowsAColumnWithoutAValueAsUnsupported() {
        String query = "FROM ne | EVAL o = items | NESTED_EXPAND items | KEEP id, o, items";
        List<DataType> withValues = nestedAnalyzerWithValues().statement(query).output().stream().map(Attribute::resultType).toList();
        assertThat(withValues, equalTo(List.of(DataType.KEYWORD, DataType.NESTED, DataType.NESTED)));
        List<DataType> withoutValues = nestedAnalyzerWithoutValues().statement(query).output().stream().map(Attribute::resultType).toList();
        assertThat(withoutValues, equalTo(List.of(DataType.KEYWORD, DataType.UNSUPPORTED, DataType.UNSUPPORTED)));
        String lookup = "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items";
        List<DataType> fromLookup = nestedAnalyzerWithValues().statement(lookup).output().stream().map(Attribute::resultType).toList();
        assertThat(fromLookup, equalTo(List.of(DataType.KEYWORD, DataType.UNSUPPORTED)));
        assertThat(new ColumnInfoImpl("items", DataType.NESTED, null).outputType(), equalTo("nested"));
    }

    public void testTheCollectionColumnsOfAMergeOfExpansionsHoldTheirValues() {
        for (String query : List.of(
            "FROM ne | FORK (NESTED_EXPAND items) (NESTED_EXPAND items)",
            "FROM ne | FORK (NESTED_EXPAND items) (WHERE id == \"1\")",
            "FROM (FROM ne | NESTED_EXPAND items), (FROM ne | NESTED_EXPAND items)"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            assertThat(query, columnsOfNulls(plan), is(empty()));
            assertThat(query, names(plan), hasItems("items", "items.sku"));
        }
    }

    public void testTheCollectionColumnOfAMergeIsNotAValue() {
        for (String query : List.of(
            "FROM ne | FORK (NESTED_EXPAND items) (NESTED_EXPAND items) | WHERE items IS NOT NULL",
            "FROM (FROM ne | NESTED_EXPAND items), (FROM ne | NESTED_EXPAND items) | EVAL s = items IS NULL"
        )) {
            nestedAnalyzer().error(query, containsString(COLUMN_ERROR));
        }
    }

    /** The collection column is one of the columns an {@code IN} subquery returns, as it is one of the result, and is no value. */
    public void testAnInSubqueryCountsACollectionColumn() {
        assumeTrue("requires IN subqueries", EsqlCapabilities.Cap.WHERE_IN_SUBQUERY.isEnabled());
        nestedAnalyzer().error(
            "FROM ne | WHERE id IN (FROM ne | WHERE NESTED_ANY(items, items.qty > 1) | KEEP i*)",
            containsString("IN subquery must return exactly one column, found [id, items]")
        );
        nestedAnalyzer().error(
            "FROM ne | WHERE id IN (FROM ne | WHERE NESTED_ANY(items, items.qty > 1) | KEEP items)",
            containsString(COLUMN_ERROR)
        );
    }

    /** {@code INTO} writes no collection column, whether it holds the nested objects of its row or, on an older cluster, nulls. */
    public void testIntoGetsNoCollectionColumn() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        for (TestAnalyzer analyzer : List.of(nestedAnalyzerWithValues(), nestedAnalyzerWithoutValues())) {
            List<Attribute> written = new ArrayList<>();
            analyzer.statement("FROM ne | NESTED_EXPAND items | EVAL o = items | INTO dst")
                .forEachDown(Into.class, into -> written.addAll(into.child().output()));
            assertThat(written.stream().map(Attribute::name).toList(), hasItems("id", "items.sku"));
            assertThat(written.stream().filter(CollectionColumnBoundary::isCollectionColumn).toList(), is(empty()));
        }
    }

    /** Only the write leaves a collection out: a {@code DEDUP} before it compares the nested objects, as it does without the write. */
    public void testDedupBeforeIntoComparesACollectionThatHoldsItsValue() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        LogicalPlan plan = nestedAnalyzerWithValues().statement("FROM ne | KEEP id, items | DEDUP | INTO dst");
        List<String> keys = new ArrayList<>();
        plan.forEachDown(Dedup.class, dedup -> dedup.keys().forEach(key -> keys.add(key.name())));
        assertThat(keys, equalTo(List.of("id", "items")));
        plan.forEachDown(Into.class, into -> assertThat(valueColumns(into.child()), is(empty())));
    }

    /** A column holds its value, or none, at every node that has it: a copy is not read at one node and nulls at the next. */
    public void testACopyBelowIntoHoldsTheSameAtEveryNode() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        for (String query : List.of(
            "FROM ne | EVAL o = items | KEEP id, o | INTO dst",
            "FROM ne | NESTED_EXPAND items | EVAL o = items | KEEP id, o | INTO dst",
            "FROM ne | RENAME items AS o | KEEP id, o | INTO dst"
        )) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            Map<NameId, Boolean> alwaysNull = new HashMap<>();
            plan.forEachDown(p -> p.output().forEach(column -> {
                Boolean other = alwaysNull.putIfAbsent(column.id(), column.isAlwaysNull());
                assertThat(query + " at " + p.nodeName() + ": " + column, other == null || other == column.isAlwaysNull(), is(true));
            }));
            plan.forEachDown(Into.class, into -> assertThat(query, valueColumns(into.child()), is(empty())));
        }
    }

    public void testNoNodeAboveTheIndexHoldsThePrivateSchemaOfACollectionColumnWithoutANestedCommand() {
        for (String query : List.of("FROM ne | KEEP *", "FROM ne | EVAL x = 1", "FROM ne | EVAL o = items | KEEP id, o")) {
            List<String> leaked = new ArrayList<>();
            nestedAnalyzer().statement(query).forEachDown(plan -> {
                if (plan instanceof EsRelation == false) {
                    plan.output().stream().map(Attribute::name).filter(n -> n.startsWith("$$")).forEach(leaked::add);
                }
            });
            assertThat(query, leaked, is(empty()));
        }
    }

    /**
     * Where a node does not know the nested type yet, the parent is an unsupported column like any other, and the nested commands,
     * which find the collection through that column, are rejected.
     */
    public void testTheParentIsAnUnsupportedColumnWhereNoNodeKnowsTheNestedTypeYet() {
        TestAnalyzer analyzer = analyzerWithoutTheNestedType();
        analyzer.error("FROM nm | WHERE items IS NOT NULL", containsString("Cannot use field [items] with unsupported type [nested]"));
        analyzer.error("FROM nm | NESTED_EXPAND items", containsString("NESTED_EXPAND requires all nodes to support the nested type"));
        for (String query : List.of(
            "FROM nm | WHERE NESTED_ANY(items, items.qty > 1)",
            "FROM nm | WHERE NESTED_ANY(items.qty > 1)",
            "FROM nm | EVAL hit = NESTED_ANY(items, items.qty > 1) | DROP hit"
        )) {
            analyzer.error(query, containsString("NESTED_ANY requires all nodes to support the nested type"));
        }
    }

    public void testDescribeShowsACollectionAliasAsUnsupported() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | NESTED_EXPAND items | KEEP id, o, items.sku | DESCRIBE",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(items.qty > 0) | KEEP id, o | DESCRIBE",
            "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, o, o.sku | DESCRIBE",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DESCRIBE"
        )) {
            LocalRelation described = nestedAnalyzerWithoutValues().statement(query).collect(LocalRelation.class).getFirst();
            assertThat(query, describedColumns(described), hasItem("o"));
            assertThat(query, describedType(described, "o"), equalTo("unsupported"));
        }
    }

    public void testDescribeShowsACollectionThatHoldsItsValueAsNested() {
        for (var query : Map.of(
            "FROM ne | EVAL o = items | NESTED_EXPAND items | KEEP id, o, items | DESCRIBE",
            Map.of("o", "nested", "items", "nested"),
            "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | KEEP id, items | DESCRIBE",
            Map.of("items", "unsupported"),
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o, items | DESCRIBE",
            Map.of("o", "nested", "items", "nested")
        ).entrySet()) {
            LocalRelation described = nestedAnalyzerWithValues().statement(query.getKey()).collect(LocalRelation.class).getFirst();
            query.getValue().forEach((column, type) -> assertThat(query.getKey(), describedType(described, column), equalTo(type)));
        }
    }

    /** DEDUP compares a collection column by the nested objects of its row, where it holds them. */
    public void testDedupComparesACollectionThatHoldsItsValue() {
        for (var query : Map.of(
            "FROM ne | EVAL o = items | KEEP id, o | DEDUP",
            List.of("id", "o"),
            "FROM ne | KEEP id, items | DEDUP",
            List.of("id", "items"),
            "FROM ne | EVAL o = items | NESTED_EXPAND items | KEEP id, o, items, items.sku | DEDUP",
            List.of("id", "o", "items", "items.sku")
        ).entrySet()) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query.getKey());
            List<String> keys = new ArrayList<>();
            plan.forEachDown(Dedup.class, dedup -> dedup.keys().forEach(key -> keys.add(key.name())));
            assertThat(query.getKey(), keys, equalTo(query.getValue()));
        }
    }

    /** A collection that a later {@code INTO} or merge never gets still holds its value, which an earlier {@code DEDUP} compares. */
    public void testDedupBelowAnIntoOrAMergeComparesACollectionThatDoesNotReachIt() {
        List<String> queries = new ArrayList<>(
            List.of("FROM (FROM ne | KEEP events | DEDUP | STATS rows = COUNT(*)), (FROM ne | STATS rows = COUNT(*))")
        );
        if (EsqlCapabilities.Cap.INTO_COMMAND.isEnabled()) {
            queries.add("FROM ne | KEEP events | DEDUP | STATS rows = COUNT(*) | INTO dst");
        }
        for (String query : queries) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            List<String> keys = new ArrayList<>();
            plan.forEachDown(Dedup.class, dedup -> dedup.keys().forEach(key -> keys.add(key.name())));
            assertThat(query, keys, equalTo(List.of("events")));
        }
    }

    public void testLimitByGroupsByACollectionThatHoldsItsValue() {
        assumeTrue("LIMIT BY required", EsqlCapabilities.Cap.ESQL_LIMIT_BY.isEnabled());
        for (String query : List.of("FROM ne | LIMIT 1 BY items", "FROM ne | EVAL o = items | LIMIT 1 BY o, id")) {
            LogicalPlan plan = nestedAnalyzerWithValues().statement(query);
            List<DataType> keyTypes = new ArrayList<>();
            plan.forEachDown(LimitBy.class, limitBy -> limitBy.groupings().forEach(key -> keyTypes.add(key.dataType())));
            assertThat(query, keyTypes, hasItem(DataType.NESTED));
            assertThat(query, columnsOfNulls(plan), not(hasItem("items")));
        }
    }

    /** A collection that holds no value is {@code null} in every row, so it cannot group the rows of a {@code LIMIT BY}. */
    public void testLimitByRejectsACollectionThatHoldsNoValue() {
        assumeTrue("LIMIT BY required", EsqlCapabilities.Cap.ESQL_LIMIT_BY.isEnabled());
        for (String query : List.of("FROM ne | LIMIT 1 BY items", "FROM ne | EVAL o = items | LIMIT 1 BY o, id")) {
            nestedAnalyzerWithoutValues().error(query, containsString(COLUMN_ERROR));
        }
        nestedAnalyzerWithValues().error("FROM ne_orders | LOOKUP JOIN ne_lookup ON id | LIMIT 1 BY items", containsString(COLUMN_ERROR));
    }

    public void testLimitByStillRejectsAnExpressionThatReadsACollection() {
        assumeTrue("LIMIT BY required", EsqlCapabilities.Cap.ESQL_LIMIT_BY.isEnabled());
        nestedAnalyzerWithValues().error("FROM ne | LIMIT 1 BY items IS NULL", containsString(COLUMN_ERROR));
    }

    public void testDedupLeavesOutACollectionAlias() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | NESTED_EXPAND items | KEEP id, o, items.sku | DEDUP",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(items.qty > 0) | KEEP id, o | DEDUP",
            "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, o, o.sku | DEDUP",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DEDUP"
        )) {
            LogicalPlan plan = nestedAnalyzerWithoutValues().statement(query);
            List<String> keys = new ArrayList<>();
            plan.forEachDown(Dedup.class, dedup -> dedup.keys().forEach(key -> keys.add(key.name())));
            assertThat(query, keys, hasItem("id"));
            assertThat(query, keys, not(hasItem("o")));
        }
    }

    public void testAMappedCollectionIsNoColumnOfLoadAllAndLeavesNoUnmappedFieldsBehind() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | KEEP id, o",
            "FROM ne | WHERE NESTED_ANY(items.qty > 1) | EVAL o = items | KEEP id, o",
            "FROM ne | EVAL o = items | KEEP id, o | WHERE NESTED_ANY(o, o.qty > 1)"
        )) {
            LogicalPlan plan = nestedAnalyzerWithoutValues().statement("SET unmapped_fields=\"load_all\"; " + query);
            assertThat(query, names(plan), equalTo(List.of("id", "o")));
            assertThat(query, columnsOfNulls(plan), equalTo(List.of("o")));
        }
    }

    public void testTerminalKeepOfTheParentOrOfACopyKeepsAColumnOfNulls() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP id, items",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(items.qty > 1) | KEEP id, o",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id, o",
                "FROM ne | NESTED_EXPAND items | KEEP id, items"
            )) {
                LogicalPlan plan = nestedAnalyzerWithoutValues().statement(mode + query);
                assertThat(mode + query, names(plan).getFirst(), equalTo("id"));
                assertThat(mode + query, columnsOfNulls(plan), equalTo(names(plan).subList(1, 2)));
            }
        }
    }

    public void testTheKeptParentIsStillNotAValue() {
        for (String command : List.of("WHERE items IS NOT NULL", "EVAL s = items IS NULL", "SORT items", "STATS c = COUNT(items)")) {
            nestedAnalyzer().error("FROM ne | KEEP id, items | " + command, containsString(COLUMN_ERROR));
        }
    }

    public void testTheParentIsNotAValue() {
        for (String command : List.of(
            "WHERE items IS NOT NULL",
            "EVAL s = items IS NULL",
            "SORT items",
            "STATS c = COUNT(items)",
            "STATS c = COUNT(*) BY items",
            "MV_EXPAND items"
        )) {
            nestedAnalyzer().error("FROM ne | " + command, containsString(COLUMN_ERROR));
        }
    }

    public void testAnAliasOfTheParentIsNotAValue() {
        nestedAnalyzer().error("FROM ne | EVAL o = items | EVAL s = TO_STRING(o)", containsString("found value [o] type [nested]"));
        nestedAnalyzer().error("FROM ne | RENAME items AS i | WHERE i IS NOT NULL", containsString(COLUMN_ERROR));
    }

    /** A copy that a later alias of the same {@code EVAL} shadows is no output column, but reading it is still reading the collection. */
    public void testAShadowedCopyOfTheParentIsNotAValue() {
        nestedAnalyzer().error(
            "FROM ne | WHERE NESTED_ANY(items, items.qty > 1) | EVAL c = items, c = c IS NULL | KEEP c",
            containsString("[c] is a nested collection [items]")
        );
    }

    public void testACopyOfACopyOfTheParentIsNotAValue() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | WHERE o IS NOT NULL",
            "FROM ne | EVAL o = items | STATS c = COUNT(*) BY o",
            "FROM ne | EVAL o = items | SORT o",
            "FROM ne | EVAL o = items | EVAL x = o | WHERE x IS NOT NULL",
            "FROM ne | EVAL o = items | RENAME o AS p | WHERE p IS NULL",
            "FROM ne | EVAL items = items | WHERE items IS NOT NULL"
        )) {
            nestedAnalyzer().error(query, containsString(COLUMN_ERROR + "items]"));
        }
    }

    public void testACopyOfTheParentIsAColumnOfNullsInTheOutput() {
        for (List<String> queryAndCopy : List.of(
            List.of("FROM ne | EVAL o = items", "o"),
            List.of("FROM ne | EVAL o = items | KEEP *", "o"),
            List.of("FROM ne | EVAL o = items | RENAME o AS p", "p"),
            List.of("FROM ne | EVAL o = items | NESTED_EXPAND o", "o"),
            List.of("FROM ne | EVAL items = items", "items")
        )) {
            String query = queryAndCopy.get(0);
            LogicalPlan plan = nestedAnalyzerWithoutValues().statement(query);
            assertThat(query, names(plan), hasItem("id"));
            assertThat(query, columnsOfNulls(plan), hasItem(queryAndCopy.get(1)));
        }
    }

    public void testAnAliasOfAMappedChildIsAnUnknownColumn() {
        nestedAnalyzer().error("FROM ne | EVAL o = items.qty", containsString("1:20: Unknown column [items.qty]"));
    }

    public void testAnAliasOfAnOrdinaryFieldIsAnOrdinaryColumn() {
        assertThat(names(nestedAnalyzer().statement("FROM ne | EVAL o = id | KEEP id, o")), equalTo(List.of("id", "o")));
    }

    public void testAfterStatsTheParentIsGone() {
        nestedAnalyzer().error("FROM ne | STATS c = COUNT(*) | EVAL o = items", containsString("Unknown column [items]"));
    }

    public void testAWildcardKeepBesideACopyOfTheParentStillSeesLoadedFields() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL o = items | KEEP o, * | EVAL z = missing_name | KEEP id, z"
        );
        assertThat(names(plan), equalTo(List.of("id", "z")));
    }

    public void testTheCommandsDoNotReadACollectionWhoseColumnWasRenamedOrDropped() {
        for (String before : List.of("RENAME items AS i", "DROP items")) {
            nestedAnalyzer().error("FROM ne | " + before + " | NESTED_EXPAND items", containsString("Unknown column [items]"));
            nestedAnalyzer().error(
                "FROM ne | " + before + " | WHERE NESTED_ANY(items.qty > 1)",
                containsString("Unknown column [items.qty]")
            );
            nestedAnalyzer().error(
                "FROM ne | " + before + " | WHERE NESTED_ANY(items, items.qty > 1)",
                containsString("Unknown column [items]")
            );
        }
    }

    public void testTheCommandsReadACollectionWhoseColumnIsStillThere() {
        for (String before : List.of("DROP id", "RENAME id AS k", "EVAL x = 1")) {
            assertThat(before, names(nestedAnalyzer().statement("FROM ne | " + before + " | NESTED_EXPAND items")), hasItem("items.sku"));
            List<NestedPredicate> predicates = new ArrayList<>();
            nestedAnalyzer().statement("FROM ne | " + before + " | WHERE NESTED_ANY(items.qty > 1)")
                .forEachExpressionDown(NestedPredicate.class, predicates::add);
            assertThat(before, predicates, hasSize(1));
            assertThat(before, predicates.getFirst().path(), equalTo("items"));
        }
    }

    public void testReadingACollectionColumnAsAValueSaysHowToReadIt() {
        nestedAnalyzer().error(
            "FROM ne | WHERE items IS NOT NULL",
            equalTo("1:17: [items] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY")
        );
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | NESTED_EXPAND items | WHERE o IS NOT NULL",
            equalTo("1:56: [o] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY")
        );
        nestedAnalyzer().error(
            "FROM ne | NESTED_EXPAND items | WHERE items IS NOT NULL",
            equalTo(
                "1:39: [items] is a nested collection [items] that NESTED_EXPAND already expanded; "
                    + "read its fields, such as [items.<field>]"
            )
        );
    }

    public void testAReadBeforeOrBesideTheExpansionIsNotAlreadyExpanded() {
        nestedAnalyzer().error(
            "FROM ne | WHERE items IS NOT NULL | NESTED_EXPAND items",
            equalTo("1:17: [items] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY")
        );
        nestedAnalyzer().error(
            "FROM ne | FORK (NESTED_EXPAND items) (WHERE items IS NOT NULL)",
            equalTo("1:45: [items] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY")
        );
    }

    public void testACollectionAndAValueOfTheSameNameInForkBranchesAreATypeConflict() {
        for (String query : List.of(
            "FROM ne | FORK (NESTED_EXPAND items) (EVAL items = \"x\")",
            "FROM ne | FORK (EVAL items = \"x\") (NESTED_EXPAND items)",
            "FROM ne | FORK (EVAL items = \"x\") (NESTED_EXPAND items) | WHERE items == \"x\""
        )) {
            nestedAnalyzer().error(query, containsString("Column [items] has conflicting data types in FORK branches"));
        }
    }

    public void testACollectionAndAValueOfTheSameNameInSubqueriesAreATypeConflict() {
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_items_kw",
            resolution("ne_items_kw", index("ne_items_kw", IndexMode.STANDARD, field("id", "keyword"), field("items", "keyword")))
        );
        LogicalPlan unused = analyzer.statement("FROM (FROM ne | NESTED_EXPAND items), (FROM ne_items_kw)");
        assertThat(
            unused.output().stream().filter(a -> a.name().equals("items")).map(Attribute::dataType).toList(),
            equalTo(List.of(DataType.UNSUPPORTED))
        );
        for (String query : List.of(
            "FROM (FROM ne | NESTED_EXPAND items), (FROM ne_items_kw) | WHERE items == \"x\"",
            "FROM (FROM ne_items_kw), (FROM ne | NESTED_EXPAND items) | WHERE items == \"x\""
        )) {
            analyzer.error(query, containsString("Column [items] has conflicting data types in subqueries"));
        }
    }

    public void testReadingAnExpandedCollectionWhoseFieldsAreInAnObjectSaysItIsAlreadyExpanded() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_object",
            resolution(
                "ne_object",
                index(
                    "ne_object",
                    IndexMode.STANDARD,
                    field("id", "keyword"),
                    field("items", "nested"),
                    field("items.dims", "object"),
                    field("items.dims.w", "long")
                )
            )
        );
        analyzer.error(
            "FROM ne_object | NESTED_EXPAND items | WHERE items IS NOT NULL",
            equalTo(
                "1:46: [items] is a nested collection [items] that NESTED_EXPAND already expanded; "
                    + "read its fields, such as [items.<field>]"
            )
        );
    }

    private static final String X_CONFLICT = "Cannot use field [x] due to ambiguities being mapped as [3] incompatible types: "
        + "[keyword] in [ne_clash_kw], [long] in [ne_clash_long], [nested] in [ne_clash_nested]";

    /** The nested type is a type like any other: a name that is nested in one index and a value in others is a type conflict. */
    public void testANameThatIsNestedInSomeIndicesIsATypeConflict() {
        for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            nestedAnalyzer().statementError(
                mode + "FROM ne_clash | NESTED_EXPAND items | EVAL v = x::long | KEEP v",
                containsString(X_CONFLICT)
            );
        }
    }

    public void testExpandingANameThatIsNestedInSomeIndicesOnlyFailsWithTheConflict() {
        nestedAnalyzer().error("FROM ne_clash | NESTED_EXPAND x", containsString(X_CONFLICT));
        nestedAnalyzer().error("FROM ne_clash | WHERE NESTED_ANY(x, x.y == \"a\")", containsString(X_CONFLICT));
    }

    /** An object is no type, so a name that is nested in one index and an object in another is the collection. */
    public void testANameThatIsNestedInOneIndexAndAnObjectInAnotherIsTheCollection() {
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_object_clash",
            resolution(
                "ne_object_clash",
                index("ne_oc_nested", IndexMode.STANDARD, field("items", "nested"), field("items.sku", "keyword")),
                index("ne_oc_object", IndexMode.STANDARD, field("items", "object"), field("items.qty", "long"))
            )
        );
        assertThat(onlyExpand(analyzer.statement("FROM ne_object_clash | NESTED_EXPAND items")).paths(), equalTo(List.of("sku")));
        LogicalPlan plan = analyzer.statement("FROM ne_object_clash | NESTED_EXPAND items | KEEP items.sku, items.qty");
        assertThat(types(plan), equalTo(List.of(DataType.KEYWORD, DataType.LONG)));
    }

    public void testANameThatIsNestedInAllTheIndicesThatMapItIsTheNestedColumn() {
        EsRelation relation = onlyRelation(nestedAnalyzer().statement("FROM ne_partial | NESTED_EXPAND items"));
        assertThat(
            relation.output().stream().filter(a -> a.name().equals("items")).map(Attribute::dataType).toList(),
            equalTo(List.of(DataType.NESTED))
        );
    }

    public void testACollectionRestoredToItsMappedNameIsStillTheCollection() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | RENAME items AS saved | EVAL items = saved, hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        assertThat(found.getFirst().path(), equalTo("items"));
    }

    public void testANameIsTheColumnItIsNowCalled() {
        assertThat(onlyExpand(nestedAnalyzer().statement("FROM ne | EVAL items = events | NESTED_EXPAND items")).path(), equalTo("events"));
        assertThat(
            onlyExpand(nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL o = events | NESTED_EXPAND o")).path(),
            equalTo("events")
        );
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | EVAL o = 1 | NESTED_EXPAND o",
            containsString("NESTED_EXPAND requires a mapped nested field, not [o]")
        );
    }

    public void testAnExactAliasOfTheSameEvalWinsOverAnAliasThatIsAPrefixOfIt() {
        for (String order : List.of(
            "EVAL a = items, a.b = events, hit = NESTED_ANY(a.b, true)",
            "EVAL a.b = events, a = items, hit = NESTED_ANY(a.b, true)"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement("FROM ne | " + order + " | KEEP id, hit");
            List<NestedPredicate> found = new ArrayList<>();
            plan.forEachExpressionDown(NestedPredicate.class, found::add);
            assertThat(order, found, hasSize(1));
            assertThat(order, found.getFirst().path(), equalTo("events"));
        }
    }

    public void testAnOrdinaryColumnNamedLikeAMemberKeepsItsMeaningOutsideNestedAny() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL o.qty = 100 | KEEP id, o.qty");
        assertThat(types(plan), equalTo(List.of(DataType.KEYWORD, DataType.INTEGER)));
    }

    public void testAnyDoesNotReadACollectionAliasThatALaterAssignmentOfTheSameEvalReplaced() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items, o = 1, hit = NESTED_ANY(o, true)",
            containsString("NESTED_ANY requires a nested collection first, not [o]")
        );
    }

    public void testAnyDoesNotReadACollectionAliasThatTheSameEvalAssignsAgain() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | EVAL o = 1, hit = NESTED_ANY(o, true)",
            containsString("NESTED_ANY requires a nested collection first, not [o]")
        );
        for (String query : List.of(
            "FROM ne | EVAL o = items | EVAL o = 1, hit = NESTED_ANY(o, o.qty > 1)",
            "FROM ne | EVAL o = items | EVAL o = events, hit = NESTED_ANY(o, o.qty > 1)"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [o.qty]"));
        }
    }

    public void testAnyDoesNotReadAMemberOfACollectionThatTheSameEvalAssignedAgain() {
        nestedAnalyzer().error("FROM ne | EVAL items = 1, h = NESTED_ANY(items.qty > 1)", containsString("Unknown column [items.qty]"));
    }

    public void testAnyDoesNotReadTheMappedPathOfACollectionThatIsNoColumnAnyMore() {
        for (String query : List.of(
            "FROM ne | EVAL items = 1 | WHERE NESTED_ANY(items.qty > 1)",
            "FROM ne | DROP items | WHERE NESTED_ANY(items.qty > 1)",
            "FROM ne | RENAME items AS i | WHERE NESTED_ANY(items.qty > 1)",
            "FROM ne | DROP items | EVAL hit = NESTED_ANY(items.qty > 1)",
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL items = 1 | WHERE NESTED_ANY(items.qty > 1)"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [items.qty]"));
        }
    }

    public void testAnyDoesNotReadTheOriginalNameOfACollectionAfterARenameOrADrop() {
        for (String query : List.of(
            "FROM ne | RENAME items AS i | WHERE NESTED_ANY(items, true)",
            "FROM ne | RENAME items AS i | EVAL hit = NESTED_ANY(items, items.qty > 1)",
            "FROM ne | DROP items | WHERE NESTED_ANY(items, items.qty > 1)"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [items]"));
        }
    }

    public void testAnyReadsACollectionAliasThatTheSameEvalDefinesBefore() {
        for (String query : List.of(
            "FROM ne | EVAL o = items, hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit",
            "FROM ne | EVAL o = items, hit = NESTED_ANY(o.qty > 1) | KEEP id, hit",
            "FROM ne | EVAL o = items, p = o, hit = NESTED_ANY(p, p.qty > 1) | KEEP id, hit"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            List<NestedPredicate> found = new ArrayList<>();
            plan.forEachExpressionDown(NestedPredicate.class, found::add);
            assertThat(query, found, hasSize(1));
            assertThat(query, found.getFirst().path(), equalTo("items"));
            assertThat(query, names(plan), equalTo(List.of("id", "hit")));
        }
    }

    public void testAnyReadsTheCollectionByTheCurrentNameOfTheColumn() {
        for (String query : List.of(
            "FROM ne | WHERE NESTED_ANY(items, items.qty > 1)",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1)",
            "FROM ne | RENAME items AS o | WHERE NESTED_ANY(o, o.qty > 1)"
        )) {
            List<NestedPredicate> found = new ArrayList<>();
            nestedAnalyzer().statement(query).forEachExpressionDown(NestedPredicate.class, found::add);
            assertThat(query, found, hasSize(1));
            assertThat(query, found.getFirst().path(), equalTo("items"));
        }
    }

    public void testAnyReadsTheMemberOfTheCollectionNotAnOrdinaryColumnOfThatName() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | EVAL o = items | EVAL o.qty = 100 | WHERE NESTED_ANY(o, o.sku == \"a\" AND o.qty > 2) | KEEP id",
                "FROM ne | EVAL items.qty = 100 | WHERE NESTED_ANY(items, items.sku == \"a\" AND items.qty > 2) | KEEP id",
                "FROM ne | EVAL items.qty = 100 | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > 2) | KEEP id",
                "FROM ne | EVAL o = items | EVAL o.qty = 100 | WHERE NESTED_ANY(o.sku == \"a\" AND o.qty > 2) | KEEP id",
                "FROM ne | EVAL o = items | EVAL o.qty = 100 | EVAL hit = NESTED_ANY(o, o.sku == \"a\" AND o.qty > 2) | KEEP id, hit",
                "FROM ne | EVAL o = items, o.qty = 100 | WHERE NESTED_ANY(o, o.qty > 2) | KEEP id",
                "FROM ne | RENAME id AS items.qty | WHERE NESTED_ANY(items, items.qty > 2)"
            )) {
                List<NestedPredicate> found = new ArrayList<>();
                nestedAnalyzer().statement(mode + query).forEachExpressionDown(NestedPredicate.class, found::add);
                assertThat(mode + query, found, hasSize(1));
                assertThat(mode + query, found.getFirst().path(), equalTo("items"));
                assertThat(mode + query, found.getFirst().inputs().stream().map(Attribute::dataType).toList(), hasItem(DataType.LONG));
            }
        }
    }

    public void testExpansionFindsTheCollectionByTheCurrentNameOfTheColumn() {
        for (String query : List.of(
            "FROM ne | NESTED_EXPAND items",
            "FROM ne | EVAL o = items | NESTED_EXPAND o",
            "FROM ne | RENAME items AS o | NESTED_EXPAND o",
            "FROM ne | EVAL a = items | EVAL b = a | RENAME b AS o | KEEP id, o | NESTED_EXPAND o",
            "FROM ne | EVAL o = items | DROP items | NESTED_EXPAND o"
        )) {
            assertThat(query, onlyExpand(nestedAnalyzer().statement(query)).path(), equalTo("items"));
        }
    }

    public void testKeepOfTheMappedParentBeforeAnExpansionIsAccepted() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | KEEP items | NESTED_EXPAND items",
                "FROM ne | KEEP id, items | NESTED_EXPAND items | KEEP id, items.sku",
                "FROM ne | KEEP items, id | NESTED_EXPAND items | KEEP id, items.sku",
                "FROM ne | KEEP items, * | NESTED_EXPAND items | KEEP id, items.sku"
            )) {
                assertThat(mode + query, onlyExpand(nestedAnalyzer().statement(mode + query)).path(), equalTo("items"));
            }
        }
    }

    public void testKeepOfTheMappedParentBeforeNestedAnyIsAccepted() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | KEEP id, items | WHERE NESTED_ANY(items, items.qty > 1)",
                "FROM ne | KEEP id, items | WHERE NESTED_ANY(items.qty > 1)",
                "FROM ne | KEEP id, items | EVAL hit = NESTED_ANY(items, items.qty > 1) | KEEP id, hit"
            )) {
                List<NestedPredicate> found = new ArrayList<>();
                nestedAnalyzer().statement(mode + query).forEachExpressionDown(NestedPredicate.class, found::add);
                assertThat(mode + query, found, hasSize(1));
                assertThat(mode + query, found.getFirst().path(), equalTo("items"));
            }
        }
    }

    public void testAChildReadByNestedAnyAfterAKeepOfTheParentIsNoUnmappedField() {
        for (String mode : List.of("SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            for (String query : List.of(
                "FROM ne | KEEP id, items | WHERE NESTED_ANY(items.qty > 1)",
                "FROM ne | EVAL o = items | KEEP id, o | WHERE NESTED_ANY(o, o.qty > 1)"
            )) {
                LogicalPlan plan = nestedAnalyzerWithoutValues().statement(mode + query);
                assertThat(mode + query, names(plan).getFirst(), equalTo("id"));
                assertThat(mode + query, columnsOfNulls(plan), equalTo(names(plan).subList(1, 2)));
                List<String> columns = onlyRelation(plan).output()
                    .stream()
                    .filter(a -> a.synthetic() == false)
                    .map(Attribute::name)
                    .toList();
                assertThat(mode + query, columns, not(hasItem("items.qty")));
                assertThat(mode + query, columns, not(hasItem("o.qty")));
            }
        }
    }

    public void testAnExpansionReadsTheChildrenTheColumnCarries() {
        EsIndex index = resolution(
            "ne_carried",
            index(
                "ne_carried",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("items", "nested"),
                field("items.sku", "keyword"),
                field("items.qty", "long")
            )
        ).get();
        Map<String, EsField> mapping = new HashMap<>(index.mapping());
        NestedEsField items = (NestedEsField) mapping.get("items");
        // The column carries only sku, while the private nested schema of the index still describes qty
        mapping.put("items", new NestedEsField(items, Map.of("sku", items.children().get("sku")), items.parentRuntimeFields()));
        TestAnalyzer analyzer = nestedAnalyzer().addIndex(
            "ne_carried",
            IndexResolution.valid(
                new EsIndex(index.name(), mapping, index.indexProperties(), index.originalIndices(), index.concreteIndices())
            )
        );
        for (String query : List.of("FROM ne_carried | NESTED_EXPAND items", "FROM ne_carried | EVAL o = items | NESTED_EXPAND o")) {
            assertThat(query, onlyExpand(analyzer.statement(query)).paths(), equalTo(List.of("sku")));
        }
    }

    public void testKeepOfTheMappedParentExpandsLikeKeepOfAnAlias() {
        for (String mode : MODES) {
            LogicalPlan byName = nestedAnalyzer().statement(mode + "FROM ne | KEEP items | NESTED_EXPAND items | KEEP items.qty");
            LogicalPlan byAlias = nestedAnalyzer().statement(mode + "FROM ne | EVAL o = items | KEEP o | NESTED_EXPAND o | KEEP o.qty");
            assertThat(mode, types(byName), equalTo(List.of(DataType.LONG)));
            assertThat(mode, types(byName), equalTo(types(byAlias)));
        }
    }

    private TestAnalyzer nestedAnalyzer() {
        return nestedAnalyzer(minimumVersionAtLeast(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE));
    }

    /** An analyzer for a cluster with a node that cannot read the value of a nested parent, which is then a column of nulls. */
    private static TestAnalyzer nestedAnalyzerWithoutValues() {
        return nestedAnalyzer(TransportVersionUtils.getPreviousVersion(NestedEsField.ESQL_NESTED_VALUE));
    }

    /** An analyzer for a cluster whose nodes all read the value of a nested parent. */
    private TestAnalyzer nestedAnalyzerWithValues() {
        return nestedAnalyzer(minimumVersionAtLeast(NestedEsField.ESQL_NESTED_VALUE));
    }

    private static TestAnalyzer nestedAnalyzer(TransportVersion minimumVersion) {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersion)
            .addIndex(
                "ne_clash",
                resolution(
                    "ne_clash",
                    index(
                        "ne_clash_nested",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.qty", "long"),
                        field("x", "nested"),
                        field("x.y", "keyword")
                    ),
                    index(
                        "ne_clash_long",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.qty", "long"),
                        field("x", "long")
                    ),
                    index(
                        "ne_clash_kw",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.qty", "long"),
                        field("x", "keyword")
                    )
                )
            )
            .addIndex(
                "ne_fork_clash",
                resolution(
                    "ne_fork_clash",
                    index(
                        "ne_fork_clash",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.qty", "long"),
                        field("events", "nested"),
                        field("events.qty", "keyword"),
                        field("events.start", "long")
                    )
                )
            )
            .addIndex("ne_ts_millis", resolution("ne_ts_millis", tsIndex("ne_ts_millis", "date")))
            .addIndex("ne_ts_nanos", resolution("ne_ts_nanos", tsIndex("ne_ts_nanos", "date_nanos")))
            .addIndex("ne_ts", resolution("ne_ts", tsIndex("ne_ts_a", "date"), tsIndex("ne_ts_b", "date_nanos")))
            .addIndex(
                "ne_fork_dates",
                resolution(
                    "ne_fork_dates",
                    index(
                        "ne_fork_dates",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.ts", "date"),
                        field("events", "nested"),
                        field("events.ts", "date_nanos")
                    )
                )
            )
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
                "ne_partial",
                resolution(
                    "ne_partial",
                    index("ne_partial_a", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.qty", "long")),
                    index("ne_partial_b", IndexMode.STANDARD, field("id", "keyword"))
                )
            );
    }

    /** An analyzer whose minimum transport version knows nested expansion and predicates but not the nested type. */
    private static TestAnalyzer analyzerWithoutTheNestedType() {
        TransportVersion version = NestedPredicate.VERSION;
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    index(
                        "nm",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("items", "nested"),
                        field("items.sku", "keyword"),
                        field("items.qty", "long")
                    )
                )
            )
            .build();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "nm",
            false,
            new IndexResolver.FieldsInfo(caps, version, true, false, false, false, true, true, true, null, true),
            false,
            IndexResolver.DO_NOT_GROUP
        );
        return EsqlTestUtils.analyzer().addIndex("nm", resolution).stripErrorPrefix(true).minimumTransportVersion(version);
    }

    private static List<String> describedColumns(LocalRelation relation) {
        Page page = relation.supplier().get();
        BytesRefBlock names = page.getBlock(0);
        List<String> columns = new ArrayList<>();
        for (int i = 0; i < names.getPositionCount(); i++) {
            columns.add(names.getBytesRef(i, new BytesRef()).utf8ToString());
        }
        columns.sort(String::compareTo);
        return columns;
    }

    /** The type {@code DESCRIBE} gives the column {@code name}. */
    private static String describedType(LocalRelation relation, String name) {
        Page page = relation.supplier().get();
        BytesRefBlock names = page.getBlock(0);
        BytesRefBlock types = page.getBlock(1);
        for (int i = 0; i < names.getPositionCount(); i++) {
            if (names.getBytesRef(i, new BytesRef()).utf8ToString().equals(name)) {
                return types.getBytesRef(i, new BytesRef()).utf8ToString();
            }
        }
        throw new AssertionError("no column [" + name + "]");
    }

    /** The names of the output columns of {@code plan} that are collection columns of nulls. */
    private static List<String> columnsOfNulls(LogicalPlan plan) {
        return plan.output().stream().filter(a -> a.dataType() == DataType.NESTED && a.isAlwaysNull()).map(Attribute::name).toList();
    }

    /** The names of the output columns of {@code plan} that hold the nested objects of their row. */
    private static List<String> valueColumns(LogicalPlan plan) {
        return plan.output()
            .stream()
            .filter(a -> a.dataType() == DataType.NESTED && a.isAlwaysNull() == false)
            .map(Attribute::name)
            .toList();
    }

    /** The type of each child the output column {@code name} carries, by its path. */
    private static Map<String, DataType> carriedChildTypes(LogicalPlan plan, String name) {
        return childTypes(plan.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow());
    }

    private static Map<String, DataType> childTypes(Attribute column) {
        NestedEsField field = column instanceof IndexNestedAttribute nested
            ? nested.field()
            : (NestedEsField) ((FieldAttribute) column).field();
        Map<String, DataType> types = new HashMap<>();
        field.childFields().forEach((path, child) -> types.put(path, child.getDataType()));
        return types;
    }

    /** An index whose nested field {@code items} has the one child {@code ts}, mapped as {@code type}. */
    private static FieldCapabilitiesIndexResponse tsIndex(String name, String type) {
        return index(name, IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.ts", type));
    }

    /** The child {@code path} of the field {@code items} that the relation of {@code index} reads. */
    private static EsField readChild(LogicalPlan plan, String index, String path) {
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> {
            if (relation.indexPattern().equals(index)) {
                relations.add(relation);
            }
        });
        assertThat(relations, hasSize(1));
        FieldAttribute items = (FieldAttribute) CollectionColumnBoundary.column(relations.getFirst().output(), "items");
        return ((NestedEsField) items.field()).childFields().get(path);
    }

    private static boolean carriesChildren(Attribute attribute) {
        return attribute instanceof IndexNestedAttribute
            || (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField);
    }

    private static FieldAttribute mappedParent(LogicalPlan plan) {
        return (FieldAttribute) onlyRelation(plan).output().stream().filter(a -> a.name().equals("items")).findFirst().orElseThrow();
    }

    private static EsRelation onlyRelation(LogicalPlan plan) {
        List<EsRelation> found = new ArrayList<>();
        plan.forEachDown(EsRelation.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static List<DataType> types(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::dataType).toList();
    }

    private static List<String> names(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::name).toList();
    }

    private static NestedExpand onlyExpand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }
}
