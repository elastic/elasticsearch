/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * What a name under a map-like column means, see {@link MapLike}: the column of that name if there is one, else an expression that
 * reads the child from the most specific map-like column in scope, else an unmapped name.
 * <p>
 * The indices: {@code flat} maps {@code attrs} as {@code flattened}, {@code plain} has no {@code attrs}, and the lookup index
 * {@code lk} maps {@code attrs} as {@code flattened}.
 */
public class ResolveMapValueReadsTests extends ESTestCase {

    /** The queries have no {@code LIMIT}, and the warning about the default one is not what these tests are about. */
    @Override
    protected boolean enableWarningsCheck() {
        return false;
    }

    public void testWhereReadsTheChildAndAddsNoColumn() {
        LogicalPlan plan = flat().query("FROM flat | WHERE attrs.host == \"x\"");
        assertThat(Expressions.names(plan.output()), containsInAnyOrder("id", "attrs"));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
    }

    public void testSortDissectAndGrokTakeAChild() {
        for (String command : List.of("SORT attrs.host", "DISSECT attrs.host \"%{a}-%{b}\"", "GROK attrs.host \"%{WORD:a}\"")) {
            LogicalPlan plan = flat().query("FROM flat | " + command);
            assertThat(command, Expressions.names(plan.output()), not(hasItem("attrs.host")));
            assertThat(command, mapOf(singleRead(plan)).name(), equalTo("attrs"));
        }
    }

    public void testEvalMakesTheChildAColumn() {
        LogicalPlan plan = flat().query("FROM flat | EVAL h = attrs.host | KEEP h");
        Attribute h = EsqlTestUtils.singleValue(plan.output());
        assertThat(h.name(), equalTo("h"));
        assertThat(h.dataType(), equalTo(DataType.KEYWORD));

        plan = flat().query("FROM flat | EVAL attrs.host = attrs.host | KEEP attrs.host");
        assertThat(Expressions.names(plan.output()), contains("attrs.host"));
        assertThat(reads(plan), hasSize(1));
    }

    public void testEvalFieldsSeeTheFieldsBeforeThem() {
        LogicalPlan plan = flat().query("FROM flat | EVAL a = attrs, h = a.host | KEEP h");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("a"));
    }

    public void testStatsNamesAGroupingByItsText() {
        LogicalPlan plan = flat().query("FROM flat | STATS c = COUNT(*), v = VALUES(attrs.zone) BY attrs.host");
        assertThat(Expressions.names(plan.output()), contains("c", "v", "attrs.host"));
        assertThat(reads(plan), hasSize(2));
    }

    public void testCommandsThatTakeColumnsDoNotTakeAChild() {
        for (String command : List.of(
            "KEEP attrs.host",
            "DROP attrs.host",
            "RENAME attrs.host AS h",
            "MV_EXPAND attrs.host",
            "LOOKUP JOIN lk_host ON attrs.host"
        )) {
            flat().error("FROM flat | " + command, containsString("Unknown column [attrs.host]"));
        }
    }

    public void testAColumnOfThatNameComesFirst() {
        LogicalPlan plan = flat().query("FROM flat | EVAL attrs.host = \"computed\" | WHERE attrs.host == \"x\" | KEEP attrs.host");
        assertThat(reads(plan), empty());
    }

    public void testTheMapInScopeAnswers() {
        LogicalPlan plan = flat().query("FROM flat | RENAME attrs AS a | WHERE a.host == \"x\"");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("a"));
        flat().error("FROM flat | RENAME attrs AS a | WHERE attrs.host == \"x\"", containsString("Unknown column [attrs.host]"));
        flat().error("FROM flat | DROP attrs | WHERE attrs.host == \"x\"", containsString("Unknown column [attrs.host]"));
    }

    /**
     * {@code attrs} comes from the lookup index, so {@code attrs.host} reads from the lookup index's map in every mode of
     * {@code unmapped_fields}: it is not a {@code null} under {@code nullify}, and is not loaded from the {@code _source} of
     * {@code plain} under {@code load}.
     */
    public void testTheMapOfALookupIndexAnswersInEveryMode() {
        for (String set : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            LogicalPlan plan = flat().statement(set + "FROM plain | LOOKUP JOIN lk ON id | EVAL h = attrs.host | KEEP id, h");
            Attribute map = mapOf(singleRead(plan));
            assertThat(set, map.name(), equalTo("attrs"));
            Join join = EsqlTestUtils.singleValue(plan.collect(Join.class));
            assertThat(set, join.right().outputSet().contains(map), equalTo(true));
            assertThat(set, relationFields(plan, "plain"), containsInAnyOrder("id", "name"));
        }
    }

    public void testANameUnderNoMapIsUnmapped() {
        flat().error("FROM plain | WHERE attrs.host == \"x\"", containsString("Unknown column [attrs.host]"));
        LogicalPlan plan = flat().statement("SET unmapped_fields=\"nullify\"; FROM plain | EVAL h = attrs.host | KEEP h");
        assertThat(reads(plan), empty());
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));
    }

    public void testAChildIsNotAColumnUnderNullifyOrLoad() {
        for (String mode : List.of("nullify", "load")) {
            flat().statementError(
                "SET unmapped_fields=\"" + mode + "\"; FROM flat | KEEP attrs.host",
                containsString("Unknown column [attrs.host]")
            );
        }
    }

    /**
     * A join does not take a child in its {@code ON}. A name there that could be the child of a map of either side stays an unknown
     * column in every mode of {@code unmapped_fields}: it is not nullified, and not loaded from {@code _source}.
     */
    public void testAJoinDoesNotTakeAChildInAnyMode() {
        for (String set : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            for (String query : List.of(
                // the map is on the left
                "FROM flat | LOOKUP JOIN lk_host ON attrs.host",
                "FROM flat | LOOKUP JOIN lk_name ON attrs.host == lname",
                // the map is on the right
                "FROM plain | LOOKUP JOIN lk_map ON id == lid AND attrs.host == \"x\"",
                "FROM plain | LOOKUP JOIN lk_map ON name == attrs.host"
            )) {
                flat().statementError(set + query, containsString("Unknown column [attrs.host]"));
            }
        }
    }

    public void testNoChildrenWithoutTheSetting() {
        analyzer().addIndex(flatIndex())
            .minimumTransportVersion(TransportVersion.current())
            .error("FROM flat | WHERE attrs.host == \"x\"", containsString("Unknown column [attrs.host]"));
    }

    private static TestAnalyzer flat() {
        return analyzer().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(true))
            .minimumTransportVersion(TransportVersion.current())
            .addIndex(flatIndex())
            .addIndex(
                index("plain", IndexMode.STANDARD, Map.of("id", field("id", DataType.INTEGER), "name", field("name", DataType.KEYWORD)))
            )
            .addLookupIndex(
                IndexResolution.valid(
                    index("lk", IndexMode.LOOKUP, Map.of("id", field("id", DataType.INTEGER), "attrs", field("attrs", DataType.FLATTENED)))
                )
            )
            .addLookupIndex(IndexResolution.valid(index("lk_name", IndexMode.LOOKUP, Map.of("lname", field("lname", DataType.KEYWORD)))))
            .addLookupIndex(
                IndexResolution.valid(
                    index(
                        "lk_map",
                        IndexMode.LOOKUP,
                        Map.of("lid", field("lid", DataType.INTEGER), "attrs", field("attrs", DataType.FLATTENED))
                    )
                )
            )
            .addLookupIndex(
                IndexResolution.valid(index("lk_host", IndexMode.LOOKUP, Map.of("attrs.host", field("attrs.host", DataType.KEYWORD))))
            );
    }

    private static EsIndex flatIndex() {
        return index("flat", IndexMode.STANDARD, Map.of("id", field("id", DataType.INTEGER), "attrs", field("attrs", DataType.FLATTENED)));
    }

    private static EsIndex index(String name, IndexMode mode, Map<String, EsField> fields) {
        Map<String, EsField> mapping = new LinkedHashMap<>();
        fields.keySet().stream().sorted((a, b) -> a.equals("id") ? -1 : b.equals("id") ? 1 : a.compareTo(b)).forEach(f -> {
            mapping.put(f, fields.get(f));
        });
        return new EsIndex(name, mapping, Map.of(name, new IndexProperties(mode, 0)), Map.of(), Map.of());
    }

    private static EsField field(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static List<FieldExtract> reads(LogicalPlan plan) {
        List<FieldExtract> reads = new ArrayList<>();
        plan.forEachExpressionDown(FieldExtract.class, reads::add);
        return reads;
    }

    private static FieldExtract singleRead(LogicalPlan plan) {
        return EsqlTestUtils.singleValue(reads(plan));
    }

    /** The column that {@code read} reads a child from. */
    private static Attribute mapOf(FieldExtract read) {
        Expression map = read.children().get(0);
        assertThat(map, instanceOf(Attribute.class));
        assertThat(read.children().get(1), instanceOf(Literal.class));
        return (Attribute) map;
    }

    private static List<String> relationFields(LogicalPlan plan, String index) {
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            if (relation.indexPattern().equals(index)) {
                return Expressions.names(relation.output());
            }
        }
        throw new AssertionError("no relation [" + index + "] in\n" + plan);
    }
}
