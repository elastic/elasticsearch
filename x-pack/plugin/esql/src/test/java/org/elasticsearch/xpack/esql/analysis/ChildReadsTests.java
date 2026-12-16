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
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.allOf;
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
public class ChildReadsTests extends ESTestCase {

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

    /**
     * The left side of {@code IN (subquery)} is the key of a join. A child there is read into a synthetic column below the join,
     * which is the key and is not part of the output. That holds in every mode of {@code unmapped_fields}.
     */
    public void testInSubqueryTakesAChildOnItsLeftSide() {
        for (String set : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            for (String command : List.of(
                "WHERE a.host IN (FROM plain | KEEP name)",
                "WHERE a.host NOT IN (FROM plain | KEEP name)",
                "WHERE a.host IN (FROM plain | KEEP name) OR id > 3",
                "WHERE (id, a.host) IN (FROM plain | KEEP id, name)",
                "EVAL x = a.host IN (FROM plain | KEEP name)",
                "STATS c = COUNT(*) WHERE a.host IN (FROM plain | KEEP name)"
            )) {
                String query = set + "FROM flat | RENAME attrs AS a | " + command;
                LogicalPlan plan = flat().statement(query);
                MapValueRead read = singleRead(plan);
                assertThat(query, mapOf(read).name(), equalTo("a"));
                assertThat(query, read.path(), equalTo("host"));
                Join join = EsqlTestUtils.singleValue(plan.collect(AbstractInSubqueryJoin.class));
                Attribute key = join.config().leftFields().getLast();
                assertThat(query, key.synthetic(), equalTo(true));
                Eval eval = as(join.left(), Eval.class);
                assertThat(query, EsqlTestUtils.singleValue(eval.fields()).toAttribute(), equalTo(key));
                assertThat(query, plan.output().stream().noneMatch(Attribute::synthetic), equalTo(true));
            }
        }
        // Each IN has its own join, and its own read
        LogicalPlan plan = flat().query(
            "FROM flat | EVAL x = attrs.host IN (FROM plain | KEEP name), y = attrs.zone IN (FROM plain | WHERE id > 2 | KEEP name)"
        );
        assertThat(reads(plan).stream().map(MapValueRead::path).toList(), containsInAnyOrder("host", "zone"));
        assertThat(Expressions.names(plan.output()), containsInAnyOrder("id", "attrs", "x", "y"));
        // A name under no map stays an unknown column
        flat().error("FROM flat | WHERE nope.x IN (FROM plain | KEEP name)", containsString("Unknown column [nope.x]"));
    }

    /**
     * The groupings of a {@code CHANGE_POINT} are expressions. Its value and its key are the names of columns.
     */
    public void testChangePointTakesAChildInItsGroupings() {
        LogicalPlan plan = flat().query("FROM flat | CHANGE_POINT id ON id BY attrs.host");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
        assertThat(Expressions.names(plan.output()), not(hasItem("attrs.host")));
        flat().error("FROM flat | CHANGE_POINT attrs.host ON id", containsString("Unknown column [attrs.host]"));
        flat().error("FROM flat | CHANGE_POINT id ON attrs.host", containsString("Unknown column [attrs.host]"));
    }

    public void testSortDissectAndGrokTakeAChild() {
        for (String command : List.of(
            "SORT attrs.host",
            "DISSECT attrs.host \"%{a}-%{b}\"",
            "GROK attrs.host \"%{WORD:a}\"",
            "LIMIT 1 BY attrs.host",
            "URI_PARTS u = attrs.host",
            "REGISTERED_DOMAIN d = attrs.host",
            "USER_AGENT ua = attrs.host"
        )) {
            LogicalPlan plan = flat().query("FROM flat | " + command);
            assertThat(command, Expressions.names(plan.output()), not(hasItem("attrs.host")));
            assertThat(command, mapOf(singleRead(plan)).name(), equalTo("attrs"));
        }
    }

    public void testInlineStatsTakesAChild() {
        LogicalPlan plan = flat().query("FROM flat | INLINE STATS c = COUNT(*) BY attrs.host");
        assertThat(Expressions.names(plan.output()), hasItem("attrs.host"));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
    }

    /**
     * Under {@code nullify} a branch of a union that lacks the map nullifies the name. The branch with the map does not fill that
     * column: the keyword of its child next to the null type of its sibling would be a type conflict.
     */
    public void testAUnionBranchDoesNotFillANullifiedSiblingColumn() {
        LogicalPlan plan = flat().statement(
            "SET unmapped_fields=\"nullify\"; FROM (FROM plain | KEEP id, attrs.host), (FROM flat) | KEEP attrs.host"
        );
        assertThat(reads(plan), empty());
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));
    }

    /**
     * Names under a map that are no usual path to a key.
     */
    public void testNamesThatAreNoPath() {
        // An empty segment is part of the key
        assertThat(singleRead(flat().query("FROM flat | EVAL h = `attrs..x`")).path(), equalTo(".x"));
        // Brackets are part of the key too: a key is a name and not a path into its value
        assertThat(singleRead(flat().query("FROM flat | EVAL h = `attrs.a[0]`")).path(), equalTo("a[0]"));
        // No key has the empty name, so the name is under no map
        flat().error("FROM flat | EVAL h = `attrs.`", containsString("Unknown column [attrs.]"));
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

    /**
     * The scope of a name in a field of an {@code EVAL} is the input with the fields before it, also for whether the name is
     * unmapped: after {@code attrs = "x"} the name is under no map, so {@code unmapped_fields} decides.
     */
    public void testEvalFieldsShadowTheMapForLaterFields() {
        flat().error("FROM flat | EVAL attrs = \"x\", h = attrs.host", containsString("Unknown column [attrs.host]"));
        LogicalPlan plan = flat().statement("SET unmapped_fields=\"nullify\"; FROM flat | EVAL attrs = \"x\", h = attrs.host | KEEP h");
        assertThat(reads(plan), empty());
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));

        // A field does not see the fields after it: [m] is not a map yet where [m.host] is written
        flat().error("FROM flat | EVAL h = m.host, m = attrs", containsString("Unknown column [m.host]"));
        plan = flat().statement("SET unmapped_fields=\"nullify\"; FROM flat | EVAL h = m.host, m = attrs | KEEP h");
        assertThat(reads(plan), empty());
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));

        // A field before it that is nullified in the same pass does not hide the map
        plan = flat().statement("SET unmapped_fields=\"nullify\"; FROM flat | EVAL x = nope, h = attrs.host | KEEP h");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));

        // A field before it that does not resolve does not make the child an unknown column as well
        flat().error(
            "FROM flat | EVAL x = nope, h = attrs.host",
            allOf(containsString("Unknown column [nope]"), not(containsString("Unknown column [attrs.host]")))
        );
        // But a name under a field that does not resolve is left alone, also when a map of that name is in the input
        flat().error("FROM flat | EVAL attrs = nope, h = attrs.host", containsString("Unknown column [nope]"));
    }

    public void testStatsNamesAGroupingByItsText() {
        LogicalPlan plan = flat().query("FROM flat | STATS c = COUNT(*), v = VALUES(attrs.zone) BY attrs.host");
        assertThat(Expressions.names(plan.output()), contains("c", "v", "attrs.host"));
        assertThat(reads(plan), hasSize(2));
    }

    /**
     * A grouping with a name of its own is what that name means in the aggregates, also where the name could be a child.
     */
    public void testStatsGroupingAliasComesBeforeAChild() {
        LogicalPlan plan = flat().query("FROM flat | STATS m = MAX(attrs.env) BY attrs.env = attrs.host");
        assertThat(Expressions.names(plan.output()), contains("m", "attrs.env"));
        assertThat(singleRead(plan).path(), equalTo("host"));
    }

    public void testStatsReadsAChildInAGroupingAliasAndAFilter() {
        LogicalPlan plan = flat().query("FROM flat | STATS c = COUNT(*) WHERE attrs.zone == \"a\" BY h = attrs.host");
        assertThat(Expressions.names(plan.output()), contains("c", "h"));
        assertThat(reads(plan).stream().map(MapValueRead::path).toList(), containsInAnyOrder("zone", "host"));
    }

    /**
     * The grouping {@code BY attrs.host} has that name, and an aggregate that names it refers to the grouping.
     */
    public void testStatsAggregateRefersToTheGroupingByAChild() {
        LogicalPlan plan = flat().query("FROM flat | STATS c = COUNT(*), m = MAX(attrs.host) BY attrs.host");
        assertThat(Expressions.names(plan.output()), contains("c", "m", "attrs.host"));
        assertThat(reads(plan), hasSize(1));
    }

    /**
     * Where a name is a grouping more than once, the last one is what the name means, as for groupings by other names.
     */
    public void testStatsTheLastGroupingOfANameAnswers() {
        assertAggregatesReferToTheLastGrouping("FROM flat | STATS m = MAX(attrs.env) BY attrs.env, attrs.env = attrs.host", "host");
        assertAggregatesReferToTheLastGrouping("FROM flat | STATS m = MAX(attrs.env) BY attrs.env = attrs.host, attrs.env", "env");
    }

    private static void assertAggregatesReferToTheLastGrouping(String query, String pathOfTheLastGrouping) {
        LogicalPlan plan = flat().query(query);
        List<Aggregate> found = new ArrayList<>();
        plan.forEachDown(Aggregate.class, found::add);
        assertThat(found, hasSize(1));
        Aggregate aggregate = found.getFirst();
        assertThat(aggregate.groupings(), hasSize(2));
        Alias first = (Alias) aggregate.groupings().get(0);
        Alias last = (Alias) aggregate.groupings().get(1);
        assertThat(((MapValueRead) last.child()).path(), equalTo(pathOfTheLastGrouping));
        // Both the MAX and the two outputs for the groupings name attrs.env, and all of them mean the last grouping
        assertThat(aggregate.aggregates(), hasSize(3));
        for (NamedExpression agg : aggregate.aggregates()) {
            assertThat(agg.toString(), agg.references().contains(last.toAttribute()), equalTo(true));
            assertThat(agg.toString(), agg.references().contains(first.toAttribute()), equalTo(false));
        }
    }

    /**
     * A grouping hides the column of its name from the aggregates, so a name under it has no map to be read from.
     */
    public void testStatsGroupingHidesAMapOfItsName() {
        flat().error("FROM flat | RENAME attrs AS a | STATS v = VALUES(a.host) BY a = id", containsString("Unknown column [a.host]"));
        // A grouping by a child of the map does not hide the map
        LogicalPlan plan = flat().query("FROM flat | STATS v = VALUES(attrs.host.name) BY attrs.host, TO_UPPER(attrs.zone)");
        assertThat(reads(plan).stream().map(MapValueRead::path).toList(), containsInAnyOrder("host.name", "host", "zone"));
    }

    /**
     * With the map hidden by a grouping the name is under no map, so {@code unmapped_fields} decides, as for any other name.
     */
    public void testANameUnderAMapThatAGroupingHidesIsUnmapped() {
        String query = "FROM flat | RENAME attrs AS a | STATS v = VALUES(a.host) BY a = id";
        LogicalPlan plan = flat().statement("SET unmapped_fields=\"nullify\"; " + query);
        assertThat(reads(plan), empty());
        assertThat(plan.output().getFirst().dataType(), equalTo(DataType.NULL));

        plan = flat().statement("SET unmapped_fields=\"load\"; " + query);
        assertThat(reads(plan), empty());
        assertThat(relationFields(plan, "flat"), hasItem("a.host"));
    }

    /**
     * An {@code INLINE STATS} has a grouping with a name of its own a second time, in its aggregates. Both read the child from the
     * input, also when the grouping has the name of the map.
     */
    public void testInlineStatsGroupingWithTheNameOfTheMap() {
        for (String groupings : List.of("a = a.host", "a = id, h = a.host", "h = TO_UPPER(a.host), a = id")) {
            LogicalPlan plan = flat().query("FROM flat | RENAME attrs AS a | INLINE STATS c = COUNT(*) BY " + groupings);
            List<MapValueRead> reads = reads(plan);
            assertThat(groupings, reads, hasSize(2));
            for (MapValueRead read : reads) {
                assertThat(groupings, mapOf(read).dataType(), equalTo(DataType.FLATTENED));
                assertThat(groupings, read.path(), equalTo("host"));
            }
        }
        // A name in an aggregate function still has no map to be read from
        flat().error(
            "FROM flat | RENAME attrs AS a | INLINE STATS v = VALUES(a.host) BY a = id",
            containsString("Unknown column [a.host]")
        );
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

    /**
     * A name in the place of a column is no child, so {@code unmapped_fields} decides, as for any other name that no column has.
     */
    public void testANameInThePlaceOfAColumnIsUnmapped() {
        for (String mode : List.of("nullify", "load")) {
            LogicalPlan plan = flat().statement("SET unmapped_fields=\"" + mode + "\"; FROM flat | KEEP attrs.host");
            assertThat(mode, reads(plan), empty());
            assertThat(mode, Expressions.names(plan.output()), contains("attrs.host"));
        }
    }

    /**
     * A join does not take a child in its {@code ON}. A name there that could be the child of a map of either side is no column
     * and no child, so {@code unmapped_fields} decides.
     */
    public void testAJoinDoesNotTakeAChild() {
        for (String query : List.of(
            // the map is on the left
            "FROM flat | LOOKUP JOIN lk_host ON attrs.host",
            "FROM flat | LOOKUP JOIN lk_name ON attrs.host == lname",
            // the map is on the right
            "FROM plain | LOOKUP JOIN lk_map ON id == lid AND attrs.host == \"x\"",
            "FROM plain | LOOKUP JOIN lk_map ON name == attrs.host"
        )) {
            flat().error(query, containsString("Unknown column [attrs.host]"));
        }
        for (String mode : List.of("nullify", "load")) {
            for (String on : List.of("attrs.host", "attrs.host == lname")) {
                String lookup = on.equals("attrs.host") ? "lk_host" : "lk_name";
                LogicalPlan plan = flat().statement(
                    "SET unmapped_fields=\"" + mode + "\"; FROM flat | LOOKUP JOIN " + lookup + " ON " + on
                );
                assertThat(mode + ": " + on, reads(plan), empty());
            }
        }
    }

    /**
     * A union is a union: a branch that lacks a column its sibling has fills it from the child of its map, as an index does in a
     * {@code FROM} over several indices. The child is a keyword, and is cast to the type of the sibling's column.
     */
    public void testAUnionBranchFillsASiblingColumnFromItsMap() {
        // [typed] maps attrs.host as a long
        LogicalPlan plan = flat().query("FROM typed, (FROM flat) | KEEP attrs.host");
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.LONG));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));

        plan = flat().query("FROM flat | FORK (EVAL attrs.count = 1) (WHERE true) | KEEP attrs.count");
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.INTEGER));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
    }

    /**
     * A column that is a map in one index and a keyword in another is no map while its types conflict. A name under it is an error
     * in every mode of {@code unmapped_fields}: it is not nullified and not loaded from {@code _source}, so that a later conversion
     * of the column to a map does not change what such a query returns.
     */
    public void testANameUnderAMapWithATypeConflictIsAnError() {
        for (String set : List.of("", "SET unmapped_fields=\"nullify\"; ", "SET unmapped_fields=\"load\"; ")) {
            for (String command : List.of("WHERE attrs.host == \"x\"", "EVAL h = attrs.host", "STATS c = COUNT(*) BY attrs.host")) {
                flat().statementError(
                    set + "FROM conflicted | " + command,
                    containsString("Cannot read [attrs.host] from [attrs], which has conflicting types [flattened, keyword]")
                );
            }
            flat().statementError(set + "FROM conflicted | KEEP attrs.host", containsString("Unknown column [attrs.host]"));
        }
    }

    /**
     * A {@code PROMQL} command is translated to commands that filter and group, and the names in them are resolved like any other.
     * A label matcher on a name under a map-like column therefore reads the child, where a name under no map is an absent label.
     * A label that is only grouped by is not read.
     */
    public void testALabelMatcherInPromqlReadsAChild() {
        EsIndex metrics = new EsIndex(
            "metrics",
            Map.of(
                "@timestamp",
                field("@timestamp", DataType.DATETIME),
                "cpu",
                new EsField("cpu", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC),
                "labels",
                field("labels", DataType.FLATTENED)
            ),
            Map.of("metrics", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        // PROMQL always runs with nullify
        String promql = "SET unmapped_fields=\"nullify\"; PROMQL index=metrics step=5m ";
        LogicalPlan plan = flat().addIndex(metrics).statement(promql + "cpu{labels.zone=\"a\"}");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("labels"));
        assertThat(reads(flat().addIndex(metrics).statement(promql + "sum by (labels.zone) (cpu)")), empty());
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
            .addIndex(
                index(
                    "typed",
                    IndexMode.STANDARD,
                    Map.of("id", field("id", DataType.INTEGER), "attrs.host", field("attrs.host", DataType.LONG))
                )
            )
            .addIndex(
                index(
                    "conflicted",
                    IndexMode.STANDARD,
                    Map.of(
                        "id",
                        field("id", DataType.INTEGER),
                        "attrs",
                        new InvalidMappedField("attrs", Map.of("flattened", Set.of("flat"), "keyword", Set.of("kw")))
                    )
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

    private static List<MapValueRead> reads(LogicalPlan plan) {
        List<MapValueRead> reads = new ArrayList<>();
        plan.forEachExpressionDown(MapValueRead.class, reads::add);
        return reads;
    }

    private static MapValueRead singleRead(LogicalPlan plan) {
        return EsqlTestUtils.singleValue(reads(plan));
    }

    /** The column that {@code read} reads a child from. */
    private static Attribute mapOf(MapValueRead read) {
        Expression map = read.map();
        assertThat(map, instanceOf(Attribute.class));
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
