/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTests.withInlinestatsWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * What {@link Dedup} keys on: the columns of its child that a user can see and that can tell two rows apart. Whether a key is
 * accepted is checked by {@code LIMIT BY}, so these tests cover only which columns become keys.
 */
public class DedupKeysTests extends AnalyzerTestCase {

    public DedupKeysTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withInlinestatsWarning(withDefaultLimitWarning(super.filteredWarnings()));
    }

    public void testKeysExcludeColumnOfUnsupportedType() {
        assertKeys("FROM test* | KEEP name, unsupported | DEDUP", "name");
    }

    public void testNoKeysWhenEveryColumnIsOfUnsupportedType() {
        assertKeys("FROM test* | KEEP unsupported | DEDUP");
    }

    public void testKeysIncludeConvertedUnionTypeColumn() {
        assertKeys(
            "FROM test* | EVAL multi_typed = multi_typed::long | KEEP multi_typed, name, unsupported | DEDUP",
            "multi_typed",
            "name"
        );
    }

    public void testKeysAfterEval() {
        assertKeys("FROM test* | KEEP name, unsupported | EVAL e = 1 | DEDUP", "name", "e");
    }

    public void testKeysExcludeUnsupportedColumnMissingFromAnotherSubquery() {
        assumeSubqueries();
        assertKeys("FROM (FROM test* | KEEP name, unsupported), (FROM test* | KEEP name) | DEDUP", "name");
    }

    public void testKeysExcludeColumnOfUnsupportedTypeInEverySubquery() {
        assumeSubqueries();
        assertKeys("FROM (FROM test* | KEEP name, unsupported), (FROM other* | KEEP name, unsupported) | DEDUP", "name");
    }

    public void testKeysAfterFork() {
        assumeTrue("requires FORK", EsqlCapabilities.Cap.FORK_V9.isEnabled());
        assertKeys("FROM test* | KEEP name, unsupported | FORK (WHERE name == \"a\") (WHERE name == \"b\") | DEDUP", "name", "_fork");
    }

    public void testKeysAfterInlineStats() {
        assertKeys("FROM test* | KEEP name, unsupported | INLINE STATS c = COUNT(*) BY name | DEDUP", "name", "c");
    }

    public void testKeysAfterInlineStatsInSubquery() {
        assumeSubqueries();
        assertKeys(
            "FROM (FROM test* | KEEP name, unsupported | INLINE STATS c = COUNT(*) BY name),"
                + " (FROM other* | KEEP name, unsupported) | DEDUP",
            "name",
            "c"
        );
    }

    public void testKeysOfViewAndSubquery() {
        assumeSubqueries();
        TestAnalyzer analyzer = analyzer().addIndex("test*", mapping(true))
            .addIndex("other*", mapping(false))
            .addView("v", "FROM test* | KEEP name, unsupported");
        assertKeys(analyzer, "FROM v, (FROM other* | KEEP name, unsupported) | DEDUP", "name");
    }

    public void testKeysWithUnmappedFieldsLoad() {
        assertKeys("SET unmapped_fields=\"load\"; FROM test* | KEEP name, unsupported | DEDUP", "name");
    }

    public void testKeysWithUnmappedFieldsNullify() {
        assertKeys("SET unmapped_fields=\"nullify\"; FROM test* | KEEP name, unsupported | DEDUP", "name");
    }

    public void testKeysWithUnmappedFieldsLoadAllIncludeUnmappedFieldsColumn() {
        assumeTrue("requires LOAD_ALL", EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_DEDUP_COMPARES_UNMAPPED_FIELDS.isEnabled());
        assertKeys("SET unmapped_fields=\"load_all\"; FROM test* | KEEP name, unsupported, no_such* | DEDUP", "name", "_unmapped_fields");
    }

    public void testKeysIncludeUnmappedFieldNamedByALaterCommand() {
        for (String mode : List.of("load", "nullify")) {
            LogicalPlan plan = analyzer().addIndex("test*", mapping(true))
                .statement("SET unmapped_fields=\"" + mode + "\"; FROM test* | DROP multi_typed | DEDUP | EVAL later = does_not_exist");
            Dedup dedup = dedupIn(plan);
            assertThat(mode, names(dedup.keys()), containsInAnyOrder("name", "other_name", "does_not_exist"));
            assertKeysAreVisibleColumnsOfChild(dedup);
        }
    }

    public void testReplaceChildDerivesKeysAgain() {
        Dedup dedup = dedupIn(query("FROM test* | KEEP name, unsupported | DEDUP"));
        assertThat(names(dedup.keys()), contains("name"));

        LogicalPlan wider = query("FROM test* | KEEP name, other_name, unsupported");
        assertThat(names(dedup.replaceChild(wider).keys()), contains("name", "other_name"));
    }

    public void testKeysOfUnresolvedChildAreDerivedOnceItResolves() {
        Dedup unresolved = dedupIn(TEST_PARSER.parseQuery("FROM test* | KEEP name, unsupported | DEDUP"));
        assertThat(unresolved.keys(), is(empty()));

        LogicalPlan resolved = query("FROM test* | KEEP name, unsupported");
        assertThat(names(unresolved.replaceChild(resolved).keys()), contains("name"));
    }

    public void testKeysAreReportedAtTheDedupCommandUnderTheirColumnName() {
        Dedup dedup = dedupIn(query("FROM test* | KEEP name, other_name | DEDUP"));
        assertThat(dedup.keys(), hasSize(2));
        for (Attribute key : dedup.keys()) {
            assertThat(key.source().source(), equalTo(dedup.source().source()));
            assertThat(key.source().text(), equalTo(key.name()));
        }
    }

    public void testSurrogateIsLimitByOnTheKeys() {
        Dedup dedup = dedupIn(query("FROM test* | KEEP name, other_name, unsupported | DEDUP"));
        LogicalPlan surrogate = dedup.surrogate();
        assertThat(surrogate, instanceOf(LimitBy.class));
        assertThat(((LimitBy) surrogate).groupings(), equalTo(dedup.keys()));
        assertThat(((LimitBy) surrogate).child(), equalTo(dedup.child()));
    }

    public void testSurrogateIsPlainLimitWithoutKeys() {
        Dedup dedup = dedupIn(query("FROM test* | KEEP unsupported | DEDUP"));
        LogicalPlan surrogate = dedup.surrogate();
        assertThat(surrogate, instanceOf(Limit.class));
        assertThat(((Limit) surrogate).child(), equalTo(dedup.child()));
    }

    public void testOutputKeepsEveryColumnOfTheChild() {
        Dedup dedup = dedupIn(query("FROM test* | KEEP name, unsupported | DEDUP"));
        assertThat(dedup.output(), equalTo(dedup.child().output()));
        assertThat(names(dedup.output()), contains("name", "unsupported"));
    }

    private void assertKeys(String query, String... expectedKeys) {
        assertKeys(analyzer().addIndex("test*", mapping(true)).addIndex("other*", mapping(false)), query, expectedKeys);
    }

    private void assertKeys(TestAnalyzer analyzer, String query, String... expectedKeys) {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        Dedup dedup = dedupIn(analyzer.statement(query));
        assertThat(names(dedup.keys()), containsInAnyOrder(expectedKeys));
        assertKeysAreVisibleColumnsOfChild(dedup);
    }

    private static void assertKeysAreVisibleColumnsOfChild(Dedup dedup) {
        List<String> expected = dedup.child()
            .output()
            .stream()
            .filter(attr -> attr.dataType() != DataType.DOC_DATA_TYPE)
            .filter(attr -> attr.synthetic() == false)
            .filter(attr -> (attr instanceof UnsupportedAttribute ua && ua.isAlwaysNull()) == false)
            .map(Attribute::name)
            .toList();
        assertThat(names(dedup.keys()), containsInAnyOrder(expected.toArray()));
    }

    private LogicalPlan query(String query) {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        return analyzer().addIndex("test*", mapping(true)).addIndex("other*", mapping(false)).query(query);
    }

    private static Dedup dedupIn(LogicalPlan plan) {
        List<Dedup> dedups = plan.collect(Dedup.class);
        assertThat(dedups, hasSize(1));
        return dedups.get(0);
    }

    private static List<String> names(List<? extends Expression> expressions) {
        return expressions.stream().map(e -> ((Attribute) e).name()).toList();
    }

    private static void assumeSubqueries() {
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * Two keyword columns, a column of an unsupported type and, in {@code test*} only, a union type.
     */
    private static IndexResolution mapping(boolean withUnionType) {
        Map<String, EsField> fields = new TreeMap<>(
            Map.of(
                "name",
                new EsField("name", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "other_name",
                new EsField("other_name", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "unsupported",
                new UnsupportedEsField("unsupported", List.of("ip_range"))
            )
        );
        if (withUnionType) {
            fields.put(
                "multi_typed",
                new InvalidMappedField("multi_typed", new TreeMap<>(Map.of("integer", Set.of("test1"), "long", Set.of("test2"))))
            );
        }
        String pattern = withUnionType ? "test*" : "other*";
        return IndexResolution.valid(EsIndexGenerator.esIndex(pattern, fields));
    }
}
