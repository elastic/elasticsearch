/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * A nested collection is a column: {@code EVAL o = items} gives it another name, {@code RENAME} moves it, and
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} read the collection through the column. The column is not a value, so analysis
 * removes it once those commands have used it. The indices are the ones {@link AnalyzerNestedExpandTests} describes.
 */
public class AnalyzerNestedCollectionColumnTests extends AnalyzerTestCase {
    private static final String COLUMN_ERROR = "] is a nested collection [";

    public AnalyzerNestedCollectionColumnTests(VersionMode versionMode) {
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

    public void testExpansionReadsThroughAnAlias() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | NESTED_EXPAND o");
        NestedExpand expand = onlyExpand(plan);
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("o.loc", "o.qty", "o.sku"));
        assertThat(expand.paths(), contains("loc", "qty", "sku"));
        assertThat(names(plan.output()), hasItems("id", "o.qty", "o.sku"));
        assertNoCollectionColumnLeft("collection column", plan);
    }

    public void testExpansionReadsThroughAnAliasNamedLikeItsCollection() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL items = items | NESTED_EXPAND items");
        NestedExpand expand = onlyExpand(plan);
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.loc", "items.qty", "items.sku"));
        assertNoCollectionColumnLeft("collection column", plan);
    }

    public void testAliasFollowsARename() {
        NestedExpand expand = onlyExpand(nestedAnalyzer().statement("FROM ne | EVAL o = items | RENAME o AS p | NESTED_EXPAND p"));
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("p.loc", "p.qty", "p.sku"));
    }

    public void testRenamingTheCollectionItself() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | RENAME items AS i | NESTED_EXPAND i");
        NestedExpand expand = onlyExpand(plan);
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("i.loc", "i.qty", "i.sku"));
        assertNoCollectionColumnLeft("collection column", plan);
    }

    public void testAliasWhenUnmappedFieldsAreNullified() {
        LogicalPlan plan = nestedAnalyzer().statement("SET unmapped_fields=\"nullify\"; FROM ne | EVAL i = items | NESTED_EXPAND i");
        assertThat(onlyExpand(plan).path(), equalTo("items"));
        assertThat(names(onlyExpand(plan).expanded()), contains("i.loc", "i.qty", "i.sku"));
    }

    public void testAnyThroughTheRenamedCollection() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | RENAME items AS i | WHERE NESTED_ANY(i, i.qty > 1)");
        assertThat(onlyPredicate(plan).path(), equalTo("items"));
    }

    public void testRenamedCollectionIsNotAValue() {
        nestedAnalyzer().error("FROM ne | RENAME items AS i | WHERE i IS NOT NULL", containsString(COLUMN_ERROR + "items]"));
    }

    public void testAliasSurvivesKeepAndDrop() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | DROP id | NESTED_EXPAND o",
            "FROM ne | EVAL o = items | KEEP * | NESTED_EXPAND o"
        )) {
            assertThat(query, onlyExpand(nestedAnalyzer().statement(query)).path(), equalTo("items"));
        }
    }

    public void testTwoAliasesOfTwoCollections() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL a = items, b = events | KEEP id");
        assertThat(names(plan.output()), contains("id"));
        assertNoCollectionColumnLeft("collection column", plan);
    }

    public void testALaterColumnOfTheSameNameReplacesTheEarlierAlias() {
        assertThat(
            onlyExpand(nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL o = events | NESTED_EXPAND o")).path(),
            equalTo("events")
        );
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | EVAL o = 1 | NESTED_EXPAND o",
            containsString("NESTED_EXPAND requires a mapped nested field, not [o]")
        );
    }

    public void testAnyReadsThroughAnAlias() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.sku == \"a\")");
        assertThat(onlyPredicate(plan).path(), equalTo("items"));
        assertNoCollectionColumnLeft("collection column", plan);
    }

    public void testAnyReadsThroughAnAliasWithTheCollectionsOwnNames() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | WHERE NESTED_ANY(o, items.sku == \"a\")");
        assertThat(onlyPredicate(plan).path(), equalTo("items"));
    }

    public void testAnExplicitCollectionReadsOnlyItsOwnFields() {
        for (String query : List.of(
            "FROM ne | EVAL items.extra = items | WHERE NESTED_ANY(items, items.extra.qty > 4)",
            "FROM ne | EVAL o = items, o.extra = items | WHERE NESTED_ANY(o, o.extra.qty > 4)",
            "FROM ne | EVAL items.extra = items, hit = NESTED_ANY(items, items.extra.qty > 4)"
        )) {
            nestedAnalyzer().error(query, containsString("extra.qty"));
        }
    }

    public void testAnyWithOnlyTheCollectionAndTrue() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL hit = NESTED_ANY(o, true) | KEEP id, hit");
        assertThat(onlyPredicate(plan).path(), equalTo("items"));
        assertThat(names(plan.output()), contains("id", "hit"));
    }

    public void testAnyThroughARenamedAlias() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | RENAME o AS p | WHERE NESTED_ANY(p, p.qty > 1)");
        assertThat(onlyPredicate(plan).path(), equalTo("items"));
    }

    public void testAnyAliasOfAnotherCollectionIsRejectedWithFieldsOfTheFirst() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, events.start > 1)",
            containsString("NESTED_ANY cannot read [events.start]: it is a field of [events], not of [items]")
        );
    }

    public void testAnyAliasIsNotACollectionWhenAnOrdinaryColumnReplacedIt() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | EVAL o = 1 | WHERE NESTED_ANY(o, true)",
            containsString("NESTED_ANY requires a nested collection first")
        );
    }

    public void testChildrenThroughTheAliasAreUnknownWithoutExpansion() {
        nestedAnalyzer().error("FROM ne | EVAL o = items | KEEP o.qty", containsString("Unknown column [o.qty]"));
        nestedAnalyzer().error("FROM ne | EVAL o = items | EVAL u = o.qty", containsString("Unknown column [o.qty]"));
    }

    public void testAnAliasCanTakeTheNameOfAnotherNestedCollection() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL items = events | NESTED_EXPAND items");
        assertThat(onlyExpand(plan).path(), equalTo("events"));
        LogicalPlan named = nestedAnalyzer().statement("FROM ne | EVAL items.qty = items | NESTED_EXPAND items | KEEP items.qty");
        assertThat(names(named.output()), contains("items.qty"));
    }

    public void testAfterInlineStats() {
        nestedAnalyzer().error(
            "FROM ne | INLINE STATS c = COUNT(*) BY id | EVAL o = items | NESTED_EXPAND o",
            containsString("reads each row's nested documents, so it cannot follow [INLINE STATS c = COUNT(*) BY id]")
        );
    }

    /**
     * A node that cannot read the value of a nested parent cannot read a lookup document's nested objects, see
     * {@link AnalyzerNestedLookupTests}.
     */
    public void testCollectionOfALookupIndex() {
        AnalyzerNestedExpandTests.nestedAnalyzer(TransportVersionUtils.getPreviousVersion(NestedEsField.ESQL_NESTED_CONTAINER))
            .error(
                "FROM ne_orders | LOOKUP JOIN ne_lookup ON id | EVAL o = items | NESTED_EXPAND o",
                containsString("from a LOOKUP JOIN index; that index's documents are not the rows being read")
            );
    }

    public void testIndicesDisagreeOnTheNestedPath() {
        nestedAnalyzer().error("FROM ne_conflict | EVAL o = items.sub | NESTED_EXPAND o", containsString("items.sub"));
    }

    public void testANestedObjectInsideANestedObjectIsNoColumn() {
        nestedAnalyzer().error("FROM ne | EVAL o = items.parts | NESTED_EXPAND o", containsString("Unknown column [items.parts]"));
        nestedAnalyzer().error("FROM ne | NESTED_EXPAND items.parts", containsString("NESTED_EXPAND supports one nesting level"));
    }

    public void testAliasOfAnAlias() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL p = o | NESTED_EXPAND p | KEEP id, p.sku");
        assertThat(onlyExpand(plan).path(), equalTo("items"));
    }

    public void testRenameOfACollectionWhenUnmappedFieldsAreNullifiedOrLoaded() {
        for (String mode : List.of("nullify", "load")) {
            LogicalPlan plan = nestedAnalyzer().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM ne | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku"
            );
            assertThat(mode, onlyExpand(plan).path(), equalTo("items"));
        }
    }

    public void testExpandAfterKeepingTheCollectionColumn() {
        for (String keep : List.of("KEEP id, o", "KEEP o, id", "KEEP o")) {
            LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | " + keep + " | NESTED_EXPAND o | KEEP o.sku");
            assertThat(keep, onlyExpand(plan).path(), equalTo("items"));
        }
    }

    public void testAnyAfterKeepingTheCollectionColumn() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | KEEP id, o | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id");
        assertThat(plan.output().stream().map(a -> a.name()).toList(), equalTo(List.of("id")));
    }

    public void testExpandAfterKeepingTheCollectionColumnWhenUnmappedFieldsAreNullified() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "SET unmapped_fields=\"nullify\"; FROM ne | EVAL o = items | KEEP id, o | NESTED_EXPAND o | KEEP o.sku"
        );
        assertThat(onlyExpand(plan).path(), equalTo("items"));
    }

    public void testExpandAfterAKeepThatDropsTheCollectionColumn() {
        nestedAnalyzer().error("FROM ne | EVAL o = items | KEEP id | NESTED_EXPAND o", containsString("Unknown column [o]"));
    }

    public void testAliasIsNotAColumnOfAFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | EVAL o = items | FORK (WHERE id == \"a\") (WHERE id == \"b\") | KEEP id, _fork"
        );
        assertThat(names(plan.output()), everyItem(not(equalTo("o"))));
    }

    public void testUndeclaredNameStaysAParentFieldBesideAnAlias() {
        for (String query : List.of(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL u = items.undeclared | EVAL o = items | NESTED_EXPAND o | KEEP id, u",
            "SET unmapped_fields=\"load\"; FROM ne | EVAL o = items | NESTED_EXPAND o | EVAL u = items.undeclared | KEEP id, u"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            List<EsRelation> relations = new ArrayList<>();
            plan.forEachDown(EsRelation.class, relations::add);
            assertThat(query, names(relations.getFirst().output()), hasItem("items.undeclared"));
            assertThat(query, names(plan.output()), contains("id", "u"));
        }
    }

    public void testUndeclaredNameThroughTheAliasIsNotInTheNestedScope() {
        nestedAnalyzer().statementError(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.undeclared == \"x\")",
            containsString("is outside the nested scope")
        );
    }

    public void testNameThroughTheAliasKeepsItsOrdinaryMeaningWhenLoading() {
        LogicalPlan withAlias = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL o = items | EVAL u = o.undeclared | KEEP id, u"
        );
        LogicalPlan withOrdinaryColumn = nestedAnalyzer().statement(
            "SET unmapped_fields=\"load\"; FROM ne | EVAL o = 1 | EVAL u = o.undeclared | KEEP id, u"
        );
        assertThat(names(withAlias.output()), equalTo(names(withOrdinaryColumn.output())));
        List<EsRelation> relations = new ArrayList<>();
        withAlias.forEachDown(EsRelation.class, relations::add);
        assertThat(names(relations.getFirst().output()), hasItem("o.undeclared"));
    }

    public void testPlanStaysConsistentWhenACollectionColumnIsRenamedWithoutAMerge() {
        for (String query : List.of(
            "FROM ne | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku",
            "FROM ne | RENAME items AS i | WHERE NESTED_ANY(i, i.qty > 1) | KEEP id",
            "FROM ne | EVAL o = items | KEEP id, o | RENAME o AS p | NESTED_EXPAND p | KEEP id, p.sku",
            "FROM ne | EVAL o = items | NESTED_EXPAND o | RENAME o.qty AS q | KEEP id, q",
            "FROM ne | EVAL o = items | RENAME o AS items | NESTED_EXPAND items | KEEP id",
            "FROM ne | EVAL o = items, e = events | RENAME o AS e | NESTED_EXPAND e | KEEP id"
        )) {
            for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
                LogicalPlan plan = nestedAnalyzer().statement(mode + query);
                assertNoCollectionColumnLeft(mode + query, plan);
            }
        }
    }

    public void testReadingThroughAnAliasIsNotBlockedByALaterColumnOfTheCollectionsName() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | EVAL items = 1 | NESTED_EXPAND o | KEEP id, o.sku",
            "FROM ne | EVAL o = items | EVAL items = 1 | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id",
            "FROM ne | EVAL o = items | EVAL items = 1 | EVAL hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            assertNoCollectionColumnLeft(query, plan);
        }
    }

    public void testReadingAnExpandedCollectionAsAValueSaysItWasExpanded() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | NESTED_EXPAND o | WHERE o IS NOT NULL",
            allOf(containsString("[o] is a nested collection [items]"), containsString("already expanded"))
        );
    }

    public void testTheOriginalNameOfARenamedCollectionIsNoLongerAColumn() {
        nestedAnalyzer().error(
            "FROM ne | RENAME items AS i | NESTED_EXPAND items | KEEP id, items.sku",
            containsString("NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    public void testBothCommandsFollowEveryReferenceShapeToTheSameCollection() {
        for (Reference reference : List.of(
            new Reference("FROM ne", "items", "items", "qty"),
            new Reference("FROM ne | EVAL o = items", "o", "items", "qty"),
            new Reference("FROM ne | EVAL o = items | EVAL p = o", "p", "items", "qty"),
            new Reference("FROM ne | RENAME items AS o", "o", "items", "qty"),
            new Reference("FROM ne | EVAL o = items | RENAME o AS p", "p", "items", "qty"),
            new Reference("FROM ne | KEEP id, items", "items", "items", "qty"),
            new Reference("FROM ne | EVAL o = items | KEEP id, o", "o", "items", "qty"),
            new Reference("FROM ne | EVAL o = items | EVAL o = events", "o", "events", "start"),
            new Reference("FROM ne | RENAME items AS i, events AS items", "items", "events", "start")
        )) {
            String column = reference.column();
            String field = column + "." + reference.field() + " > 1";
            for (String query : List.of(
                reference.input() + " | NESTED_EXPAND " + column,
                reference.input() + " | WHERE NESTED_ANY(" + column + ", " + field + ")",
                reference.input() + " | WHERE NESTED_ANY(" + field + ")"
            )) {
                LogicalPlan plan = nestedAnalyzer().statement(query);
                String path = query.contains("NESTED_EXPAND") ? onlyExpand(plan).path() : onlyPredicate(plan).path();
                assertThat(query, path, equalTo(reference.path()));
            }
        }
    }

    public void testAnAliasOfTheSameEvalIsTheReferenceWithAndWithoutTheCollectionArgument() {
        for (String query : List.of(
            "FROM ne | EVAL o = items, hit = NESTED_ANY(o, o.qty > 1) | KEEP id, hit",
            "FROM ne | EVAL o = items, hit = NESTED_ANY(o.qty > 1) | KEEP id, hit"
        )) {
            assertThat(query, onlyPredicate(nestedAnalyzer().statement(query)).path(), equalTo("items"));
        }
    }

    public void testALaterAssignmentOfTheSameEvalReplacesTheReference() {
        for (String query : List.of(
            "FROM ne | EVAL o = items, o = events, hit = NESTED_ANY(o, o.start > 1) | KEEP id, hit",
            "FROM ne | EVAL o = items, o = events, hit = NESTED_ANY(o.start > 1) | KEEP id, hit"
        )) {
            assertThat(query, onlyPredicate(nestedAnalyzer().statement(query)).path(), equalTo("events"));
        }
    }

    public void testAValueAssignedByTheSameEvalIsNoReference() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items, o = 1, hit = NESTED_ANY(o, true)",
            containsString("NESTED_ANY requires a nested collection first")
        );
    }

    public void testTheLongestPrefixThatIsACollectionIsTheReference() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items, o.e = events | WHERE NESTED_ANY(o.e.start > 1)");
        assertThat(onlyPredicate(plan).path(), equalTo("events"));
    }

    /** {@code input} makes {@code column} the reference of the collection at {@code path}, whose fields include {@code field}. */
    private record Reference(String input, String column, String path, String field) {}

    private TestAnalyzer nestedAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedPredicate.VERSION));
    }

    private static void assertNoCollectionColumnLeft(String query, LogicalPlan plan) {
        assertThat(names(plan.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))));
        plan.forEachDown(
            EsRelation.class,
            relation -> assertThat(names(relation.output()), everyItem(not(startsWith(NestedScopeField.PREFIX))))
        );
        assertThat(query, plan.output().stream().filter(a -> a.dataType() == DataType.SOURCE).toList(), is(empty()));
    }

    private static NestedExpand onlyExpand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static NestedPredicate onlyPredicate(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    public void testAColumnOfAnotherBranchWithTheNameOfACollectionColumnIsATypeConflictInAFork() {
        for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ")) {
            nestedAnalyzer().statementError(
                mode + "FROM ne | FORK (EVAL o = items) (EVAL o = 1) | KEEP id, o",
                containsString("Column [o] has conflicting data types in FORK branches: [INTEGER] and [NESTED]")
            );
            nestedAnalyzer().statementError(
                mode + "FROM ne | FORK (EVAL o = 1) (EVAL o = items) | KEEP id, o",
                containsString("Column [o] has conflicting data types in FORK branches: [NESTED] and [INTEGER]")
            );
        }
    }

    public void testAColumnOfAnotherBranchWithTheNameOfAnAliasStaysAColumnOfConflictingTypes() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM (FROM ne | EVAL o = items), (FROM ne | EVAL o = 1)");
        assertThat(names(plan.output()), hasItem("o"));
        assertThat(plan.output().stream().filter(a -> a.name().equals("o")).findFirst().get().dataType(), is(DataType.UNSUPPORTED));
    }

    public void testAForkWithACollectionColumnInOneBranchLeaksNoPrivateColumn() {
        for (String query : List.of(
            "FROM ne | FORK (EVAL o = items) (WHERE id == \"2\")",
            "FROM ne | FORK (EVAL o = items) (EVAL p = 1)"
        )) {
            assertNoCollectionColumnLeft(query, nestedAnalyzer().statement(query));
        }
    }

    public void testAliasIsNotAColumnOfAMergeWithoutAKeep() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | FORK (WHERE id == \"a\") (WHERE id == \"b\")",
            "FROM ne | RENAME items AS o | FORK (WHERE id == \"a\") (WHERE id == \"b\")",
            "FROM (FROM ne | EVAL o = items), (FROM ne)"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            assertNoCollectionColumnLeft(query, plan);
            assertThat(query, names(plan.output()), everyItem(not(equalTo("o"))));
        }
    }

    public void testPlanStaysConsistentWhenACollectionColumnIsKeptOrRenamedInsideABranch() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | FORK (KEEP id, o) (KEEP id) | KEEP id",
            "FROM ne | EVAL o = items | KEEP id, o | FORK (WHERE id == \"1\") (WHERE id == \"2\") | KEEP id",
            "FROM ne | FORK (RENAME items AS a) (RENAME items AS b) | KEEP id",
            "FROM (FROM ne | EVAL o = items | KEEP id, o), (FROM ne | EVAL o = items | KEEP id, o) | KEEP id",
            "FROM (FROM ne | EVAL o = items | KEEP id, o), (FROM ne | EVAL o = events | KEEP id, o) | KEEP id",
            "FROM (FROM ne | EVAL o = items | KEEP id, o), (FROM ne | EVAL o = items | KEEP id, o) | NESTED_EXPAND o | KEEP id, o.sku"
        )) {
            for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
                LogicalPlan plan = nestedAnalyzer().statement(mode + query);
                assertNoCollectionColumnLeft(mode + query, plan);
            }
        }
    }

    public void testReadingAnAliasAfterAForkIsRejected() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items | FORK (WHERE id == \"a\") (WHERE id == \"b\") | WHERE o IS NOT NULL | KEEP id",
            containsString(COLUMN_ERROR)
        );
    }

}
