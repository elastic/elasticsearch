/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.resolution;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * The parent of a nested object is an ordinary column of an internal nested type, found when the mapping is read. Ordinary
 * column resolution, with no nested-specific rewriting, carries it through {@code EVAL}, {@code RENAME} and {@code KEEP}, and
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} find the collection by the current name of the column.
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

    public void testTheParentColumnIsNotInTheOutput() {
        for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            for (String query : List.of(
                "FROM ne | NESTED_EXPAND items",
                "FROM ne | EVAL o = items | NESTED_EXPAND o",
                "FROM ne | RENAME items AS i | NESTED_EXPAND i | KEEP *",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP *"
            )) {
                LogicalPlan plan = nestedAnalyzer().statement(mode + query);
                assertThat(mode + query, plan.output().stream().filter(a -> a.dataType() == DataType.NESTED).toList(), hasSize(0));
            }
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

    public void testKeepOfTheMappedParentExpandsLikeKeepOfAnAlias() {
        for (String mode : MODES) {
            LogicalPlan byName = nestedAnalyzer().statement(mode + "FROM ne | KEEP items | NESTED_EXPAND items | KEEP items.qty");
            LogicalPlan byAlias = nestedAnalyzer().statement(mode + "FROM ne | EVAL o = items | KEEP o | NESTED_EXPAND o | KEEP o.qty");
            assertThat(mode, types(byName), equalTo(List.of(DataType.LONG)));
            assertThat(mode, types(byName), equalTo(types(byAlias)));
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

    public void testKeepOfTheMappedParentBeforeAMergeStillExpandsAfterIt() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | KEEP id, items | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id",
                "FROM (FROM ne | KEEP id, items), (FROM ne | KEEP id, items) | NESTED_EXPAND items | KEEP id",
                "FROM (FROM ne | KEEP id, items), (FROM ne) | WHERE NESTED_ANY(items, items.qty > 1) | KEEP id"
            )) {
                LogicalPlan plan = nestedAnalyzer().statement(mode + query);
                assertThat(mode + query, names(plan), equalTo(List.of("id")));
            }
        }
    }

    public void testAnAliasOfAMergedCollectionColumnIsNotAValue() {
        for (String source : List.of("FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\")", "FROM (FROM ne), (FROM ne)")) {
            nestedAnalyzer().error(source + " | EVAL copy = items | WHERE copy IS NOT NULL | KEEP id", containsString(COLUMN_ERROR));
            nestedAnalyzer().error(source + " | EVAL copy = items | EVAL s = copy IS NULL", containsString(COLUMN_ERROR));
        }
    }

    public void testAnAliasOfAMergedCollectionColumnIsLeftOutOfTheResult() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL copy = items | KEEP id, copy",
                "FROM (FROM ne), (FROM ne) | EVAL copy = items | KEEP id, copy",
                "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | EVAL a = items | EVAL b = a | KEEP id, b",
                "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS copy | KEEP id, copy"
            )) {
                assertThat(mode + query, names(nestedAnalyzer().statement(mode + query)), equalTo(List.of("id")));
            }
        }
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

    public void testAnyDoesNotReadTheOriginalNameOfACollectionAfterARenameOrADrop() {
        for (String query : List.of(
            "FROM ne | RENAME items AS i | WHERE NESTED_ANY(items, true)",
            "FROM ne | RENAME items AS i | EVAL hit = NESTED_ANY(items, items.qty > 1)",
            "FROM ne | DROP items | WHERE NESTED_ANY(items, items.qty > 1)"
        )) {
            nestedAnalyzer().error(query, containsString("Unknown column [items]"));
        }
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

    public void testACollectionRestoredToItsMappedNameIsStillTheCollection() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | RENAME items AS saved | EVAL items = saved, hit = NESTED_ANY(items.qty > 1) | KEEP id, hit"
        );
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        assertThat(found.getFirst().path(), equalTo("items"));
    }

    public void testDescribeLeavesOutTheCollectionColumnWhereNoNodeKnowsTheNestedTypeYet() {
        LogicalPlan plan = analyzerWithoutTheNestedType().statement("FROM nm | NESTED_EXPAND items | DESCRIBE");
        assertThat(describedColumns(plan.collect(LocalRelation.class).getFirst()), equalTo(List.of("id", "items.qty", "items.sku")));
    }

    public void testDescribeLeavesOutACollectionAlias() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, o, o.sku | DESCRIBE",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DESCRIBE",
            "FROM ne | EVAL o = items | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DESCRIBE"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            assertThat(query, describedColumns(plan.collect(LocalRelation.class).getFirst()), not(hasItem("o")));
        }
    }

    public void testDedupLeavesOutACollectionAlias() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | NESTED_EXPAND o | KEEP id, o, o.sku | DEDUP",
            "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DEDUP",
            "FROM ne | EVAL o = items | FORK (WHERE id == \"1\") (WHERE id == \"2\") "
                + "| WHERE NESTED_ANY(o, o.qty > 0) | KEEP id, o | DEDUP"
        )) {
            LogicalPlan plan = nestedAnalyzer().statement(query);
            List<String> keys = new ArrayList<>();
            plan.forEachDown(Dedup.class, dedup -> dedup.keys().forEach(key -> keys.add(key.name())));
            assertThat(query, keys, hasItem("id"));
            assertThat(query, keys, not(hasItem("o")));
        }
    }

    public void testAnyDoesNotReadACollectionAliasThatALaterAssignmentOfTheSameEvalReplaced() {
        nestedAnalyzer().error(
            "FROM ne | EVAL o = items, o = 1, hit = NESTED_ANY(o, true)",
            containsString("NESTED_ANY requires a nested collection first, not [o]")
        );
    }

    public void testTheCommandsWorkWhereNoNodeKnowsTheNestedTypeYet() {
        TestAnalyzer analyzer = analyzerWithoutTheNestedType();
        LogicalPlan expand = analyzer.statement("FROM nm | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(onlyExpand(expand).path(), equalTo("items"));
        assertThat(names(expand), equalTo(List.of("id", "items.sku")));
        for (String query : List.of(
            "FROM nm | WHERE NESTED_ANY(items, items.qty > 1)",
            "FROM nm | WHERE NESTED_ANY(items.qty > 1)",
            "FROM nm | EVAL hit = NESTED_ANY(items, items.qty > 1) | DROP hit"
        )) {
            LogicalPlan plan = analyzer.statement(query);
            List<NestedPredicate> found = new ArrayList<>();
            plan.forEachExpressionDown(NestedPredicate.class, found::add);
            assertThat(query, found, hasSize(1));
            assertThat(query, names(plan), equalTo(List.of("id")));
        }
    }

    public void testAMappedCollectionIsNoColumnOfLoadAllAndLeavesNoUnmappedFieldsBehind() {
        for (String query : List.of(
            "FROM ne | EVAL o = items | KEEP id, o",
            "FROM ne | EVAL o = items | KEEP id, o | WHERE NESTED_ANY(o, o.qty > 1)"
        )) {
            assertThat(query, names(nestedAnalyzer().statement("SET unmapped_fields=\"load_all\"; " + query)), equalTo(List.of("id")));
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

    public void testAnOrdinaryColumnNamedLikeAMemberKeepsItsMeaningOutsideNestedAny() {
        LogicalPlan plan = nestedAnalyzer().statement("FROM ne | EVAL o = items | EVAL o.qty = 100 | KEEP id, o.qty");
        assertThat(types(plan), equalTo(List.of(DataType.KEYWORD, DataType.INTEGER)));
    }

    public void testAnyDoesNotReadAMemberOfACollectionThatTheSameEvalAssignedAgain() {
        nestedAnalyzer().error("FROM ne | EVAL items = 1, h = NESTED_ANY(items.qty > 1)", containsString("Unknown column [items.qty]"));
    }

    public void testTerminalKeepOfTheMappedParentOfAQueryThatReadsNestedLeavesItOutOfTheResultLikeKeepOfAnAlias() {
        for (String mode : MODES) {
            for (String query : List.of(
                "FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP items",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP o",
                "FROM ne | NESTED_EXPAND items | KEEP items"
            )) {
                assertThat(mode + query, nestedAnalyzer().statement(mode + query).output(), is(empty()));
            }
            for (String query : List.of(
                "FROM ne | WHERE NESTED_ANY(items.qty > 1) | KEEP id, items",
                "FROM ne | EVAL o = items | WHERE NESTED_ANY(o, o.qty > 1) | KEEP id, o",
                "FROM ne | NESTED_EXPAND items | KEEP id, items"
            )) {
                assertThat(mode + query, names(nestedAnalyzer().statement(mode + query)), equalTo(List.of("id")));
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

    public void testANameThatIsNestedInSomeIndicesIsTheValueOfTheOthers() {
        for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            LogicalPlan plan = nestedAnalyzer().statement(mode + "FROM ne_clash | NESTED_EXPAND items | EVAL v = x::long | KEEP v");
            assertThat(mode, plan.output().get(0).dataType(), equalTo(DataType.LONG));
        }
    }

    public void testExpandingANameThatIsNestedInSomeIndicesOnlyFails() {
        nestedAnalyzer().error("FROM ne_clash | NESTED_EXPAND x", containsString("NESTED_EXPAND cannot read [x]: [x] is [nested] in"));
    }

    public void testANameThatIsNestedInAllTheIndicesThatMapItIsTheNestedColumn() {
        EsRelation relation = onlyRelation(nestedAnalyzer().statement("FROM ne_partial | NESTED_EXPAND items"));
        assertThat(
            relation.output().stream().filter(a -> a.name().equals("items")).map(Attribute::dataType).toList(),
            equalTo(List.of(DataType.NESTED))
        );
    }

    public void testAForkBranchValueOfTheNameOfAnotherBranchCollectionWins() {
        for (String mode : List.of("", "SET unmapped_fields=\"nullify\"; ")) {
            LogicalPlan plan = nestedAnalyzer().statement(mode + "FROM ne | FORK (EVAL o = items) (EVAL o = 1) | KEEP id, o");
            assertThat(mode, plan.output().get(1).dataType(), equalTo(DataType.INTEGER));
        }
    }

    public void testAForkOfTwoCollectionBranchesStillExpandsAfterTheFork() {
        LogicalPlan plan = nestedAnalyzer().statement(
            "FROM ne | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items | KEEP id"
        );
        assertThat(plan.output().stream().map(Attribute::name).toList(), not(hasItem("items")));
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

    private TestAnalyzer nestedAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedPredicate.VERSION))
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
                "ne_partial",
                resolution(
                    "ne_partial",
                    index("ne_partial_a", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.qty", "long")),
                    index("ne_partial_b", IndexMode.STANDARD, field("id", "keyword"))
                )
            );
    }

    private TestAnalyzer analyzerWithoutTheNestedType() {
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
