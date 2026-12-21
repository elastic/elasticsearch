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
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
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
 * What a name under a map-like column means, see {@link ChildReads}: the
 * column of that name if there is one, else an expression that reads the child from the most specific map-like column in scope,
 * else an unmapped name.
 * <p>
 * The indices: {@code flat} maps {@code attrs} as {@code flattened}, {@code plain} has no {@code attrs}, and the lookup index
 * {@code lk} maps {@code attrs} as {@code flattened}.
 * <p>
 * {@code flat} has no column for a key of {@code attrs}, so a name under {@code attrs} is a child there. The index resolver gives
 * the index of a {@code FROM} a column for each key that the query names, which is what {@code keyed} looks like: there the
 * column comes first, see {@link #testAKeyColumnOfTheIndexComesFirst}.
 */
public class ChildReadsTests extends ESTestCase {

    private static final List<String> UNMAPPED_MODES = List.of("nullify", "load", "load_all");
    private static final List<String> MODES = List.of(
        "",
        "SET unmapped_fields=\"nullify\"; ",
        "SET unmapped_fields=\"load\"; ",
        "SET unmapped_fields=\"load_all\"; "
    );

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

    public void testSortTakesAChild() {
        LogicalPlan plan = flat().query("FROM flat | SORT attrs.host");
        assertThat(Expressions.names(plan.output()), not(hasItem("attrs.host")));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
    }

    /**
     * These commands take an expression, so a child there is read and adds no column.
     */
    public void testCommandsThatTakeAnExpressionTakeAChild() {
        for (String command : List.of(
            "DISSECT attrs.host \"%{a}-%{b}\"",
            "GROK attrs.host \"%{WORD:a}\"",
            "LIMIT 1 BY attrs.host",
            "URI_PARTS u = attrs.host",
            "REGISTERED_DOMAIN d = attrs.host",
            "USER_AGENT ua = attrs.host",
            "IP_LOCATION loc = attrs.host WITH { \"database_file\": \"GeoLite2-City.mmdb\" }",
            "COMPLETION c = attrs.host WITH { \"inference_id\": \"completion-inference-id\" }",
            "RERANK \"query\" ON attrs.host WITH { \"inference_id\": \"reranking-inference-id\" }",
            "CHANGE_POINT id ON id BY attrs.host"
        )) {
            LogicalPlan plan = flat().addAnalysisTestsInferenceResolution().query("FROM flat | " + command);
            assertThat(command, Expressions.names(plan.output()), not(hasItem("attrs.host")));
            assertThat(command, mapOf(singleRead(plan)).name(), equalTo("attrs"));
        }
    }

    /**
     * The value and the key of a {@code CHANGE_POINT} are the names of columns, and so is the column that a command adds.
     */
    public void testNamesOfColumnsInCommandsThatTakeAnExpression() {
        flat().error("FROM flat | CHANGE_POINT attrs.host ON id", containsString("Unknown column [attrs.host]"));
        flat().error("FROM flat | CHANGE_POINT id ON attrs.host", containsString("Unknown column [attrs.host]"));
        // The column that the command adds may have the name of a child, and is that column afterwards
        LogicalPlan plan = flat().query("FROM flat | URI_PARTS attrs.u = attrs.host | KEEP attrs.u.*");
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
        assertThat(singleRead(plan).path(), equalTo("host"));
    }

    public void testInlineStatsTakesAChild() {
        LogicalPlan plan = flat().query("FROM flat | INLINE STATS c = COUNT(*) BY attrs.host");
        assertThat(Expressions.names(plan.output()), hasItem("attrs.host"));
        assertThat(mapOf(singleRead(plan)).name(), equalTo("attrs"));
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
    }

    /**
     * A name that is written before its map is in scope is unmapped, in one {@code EVAL} like in a chain of them: the map that a
     * later field or command defines does not answer it.
     */
    public void testANameBeforeItsMapIsInScopeIsUnmappedInOneEvalLikeInAChain() {
        for (String eval : List.of("EVAL h = m.host, m = attrs", "EVAL h = m.host | EVAL m = attrs")) {
            flat().error("FROM flat | " + eval, containsString("Unknown column [m.host]"));
            for (String mode : UNMAPPED_MODES) {
                String query = "SET unmapped_fields=\"" + mode + "\"; FROM flat | " + eval + " | KEEP h, m";
                LogicalPlan plan = flat().statement(query);
                assertThat(query, reads(plan), empty());
                assertThat(query, relationFields(plan, "flat"), hasItem("m.host"));
                assertThat(query, Expressions.names(plan.output()), contains("h", "m"));
                assertThat(query, plan.output().get(1).dataType(), equalTo(DataType.FLATTENED));
            }
        }
    }

    /**
     * A field of an {@code EVAL} that is not resolved yet is in the scope of the fields after it all the same, under its name: it
     * hides the map of that name, and it is the column of that name.
     * <ol>
     * <li>{@code attrs = nope} does not resolve at first, and {@code attrs.host} waits: what is under {@code attrs} is not known.</li>
     * <li>{@code nope} is nullified or loaded, so {@code attrs} is a column that is no map.</li>
     * <li>{@code attrs.host} is under no map and no column: it is unmapped.</li>
     * </ol>
     */
    public void testAnEvalFieldThatIsNotResolvedYetHidesTheMap() {
        for (String mode : UNMAPPED_MODES) {
            String set = "SET unmapped_fields=\"" + mode + "\"; ";
            LogicalPlan plan = flat().statement(set + "FROM flat | EVAL attrs = nope, h = attrs.host | KEEP h");
            assertThat(mode, reads(plan), empty());
            assertThat(mode, relationFields(plan, "flat"), hasItem("attrs.host"));

            // The field has the very name: a column comes first
            plan = flat().statement(set + "FROM flat | EVAL attrs.host = nope, h = attrs.host | KEEP h");
            assertThat(mode, reads(plan), empty());
            assertThat(mode, relationFields(plan, "flat"), not(hasItem("attrs.host")));

            // A more specific map that is in scope still answers
            plan = flat().statement(set + "FROM flat | EVAL a.b = attrs, a = nope, h = a.b.host | KEEP h");
            assertThat(mode, mapOf(singleRead(plan)).name(), equalTo("a.b"));
        }
        flat().error(
            "FROM flat | EVAL attrs = nope, h = attrs.host",
            allOf(containsString("Unknown column [nope]"), containsString("Unknown column [attrs.host]"))
        );
    }

    /**
     * A name is resolved where it is written. Once its map is gone the same name is unmapped, and the earlier use still reads the
     * map, although the unmapped name is a field of the index then.
     */
    public void testANameIsAChildOnlyWhereItsMapIsInScope() {
        for (String mode : UNMAPPED_MODES) {
            LogicalPlan plan = flat().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM flat | RENAME attrs AS a | EVAL h = a.host | DROP a | EVAL g = a.host"
            );
            assertThat(mode, mapOf(singleRead(plan)).name(), equalTo("a"));
            assertThat(mode, relationFields(plan, "flat"), hasItem("a.host"));
        }
    }

    /**
     * A renaming of a name that an earlier renaming made out of an unmapped one.
     */
    public void testRenamingAnUnmappedNameTwice() {
        for (String mode : UNMAPPED_MODES) {
            String set = "SET unmapped_fields=\"" + mode + "\"; ";
            LogicalPlan plan = flat().statement(set + "FROM flat | RENAME missing AS b, b AS c, c AS d | KEEP d");
            assertThat(mode, Expressions.names(plan.output()), contains("d"));
            assertThat(mode, relationFields(plan, "flat"), hasItem("missing"));
            // [c] is no map, so [c.host] is unmapped
            plan = flat().statement(set + "FROM flat | RENAME missing AS b, b AS c, c.host AS d | KEEP d");
            assertThat(mode, reads(plan), empty());
            assertThat(mode, relationFields(plan, "flat"), hasItem("c.host"));
        }
    }

    /**
     * A name under a grouping that is not resolved yet waits for the grouping, as it does under an {@code EVAL} field: the grouping
     * {@code a.copy} is a map once {@code nope} is nullified, and the most specific map answers {@code a.copy.host}.
     */
    public void testAnAggregateUnderAGroupingThatIsNotResolvedYet() {
        LogicalPlan plan = flat().statement(
            "SET unmapped_fields=\"nullify\"; FROM flat | RENAME attrs AS a | STATS v = VALUES(a.copy.host) BY a.copy = COALESCE(nope, a)"
        );
        ChildRead read = singleRead(plan);
        assertThat(mapOf(read).name(), equalTo("a.copy"));
        assertThat(read.path(), equalTo("host"));
    }

    /**
     * Renaming a name to itself leaves it what it was, here an unmapped field that is no map, so the name under it is unmapped too.
     * The renaming itself does nothing and does not read {@code a}, so only {@code a.host} becomes a field of the index.
     */
    public void testANameUnderAnUnmappedNameThatIsRenamedToItself() {
        for (String mode : UNMAPPED_MODES) {
            String set = "SET unmapped_fields=\"" + mode + "\"; ";
            LogicalPlan plan = flat().statement(set + "FROM plain | RENAME a AS a, a.host AS h");
            assertThat(mode, relationFields(plan, "plain"), hasItem("a.host"));
            assertThat(mode, reads(plan), empty());
        }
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

    /**
     * Nor do they take a child of a map that has another name than in the index. The name is a child there, not an unmapped
     * field, so it is an unknown column in every mode of {@code unmapped_fields}.
     */
    public void testCommandsThatTakeColumnsDoNotTakeAChildOfARenamedMap() {
        for (String command : List.of("KEEP a.host", "DROP a.host", "RENAME a.host AS h", "MV_EXPAND a.host")) {
            for (String set : MODES) {
                flat().statementError(set + "FROM flat | RENAME attrs AS a | " + command, containsString("Unknown column [a.host]"));
            }
        }
    }

    /**
     * The other commands that take the name of a column: a child there is an unknown column in every mode as well, and neither
     * nullified nor loaded.
     */
    public void testOtherCommandsThatTakeColumnsDoNotTakeAChild() {
        String renamed = "FROM flat | RENAME attrs AS a | ";
        for (String query : List.of(
            renamed + "ENRICH languages ON a.host",
            renamed + "FILLNULL \"x\" ON a.host",
            renamed + "WHERE a.host IN (FROM plain | KEEP name)",
            renamed + "CHANGE_POINT a.host ON id",
            renamed + "CHANGE_POINT id ON a.host",
            renamed + "EVAL k = \"x\" | HIGHLIGHT k:\"x\" ON a.host",
            "FROM flat METADATA _id, _index, _score | RENAME attrs AS a | FORK (WHERE true) (WHERE true) | FUSE KEY BY a.host"
        )) {
            for (String set : MODES) {
                flat().addAnalysisTestsEnrichResolution().statementError(set + query, containsString("Unknown column [a.host]"));
            }
        }
        // The query of a HIGHLIGHT is an expression, but takes no child yet
        for (String set : MODES) {
            flat().statementError(set + renamed + "HIGHLIGHT MATCH(a.host, \"x\")", containsString("Unknown column [a.host]"));
        }
    }

    /**
     * A pattern matches columns, and a child is no column.
     */
    public void testAPatternDoesNotMatchAChild() {
        for (String command : List.of("KEEP a.*", "DROP a.*")) {
            flat().error("FROM flat | RENAME attrs AS a | " + command, containsString("No matches found for pattern [a.*]"));
        }
    }

    /**
     * A full-text function takes a child like any other expression.
     */
    public void testAFullTextFunctionTakesAChild() {
        for (String filter : List.of("MATCH(a.host, \"x\")", "a.host:\"x\"")) {
            for (String set : MODES) {
                LogicalPlan plan = flat().statement(set + "FROM flat | RENAME attrs AS a | WHERE " + filter);
                assertThat(set + filter, mapOf(singleRead(plan)).name(), equalTo("a"));
                assertThat(set + filter, relationFields(plan, "flat"), not(hasItem("a.host")));
            }
        }
    }

    /**
     * A label matcher of PROMQL is an expression and reads a child, where the label is nullified without the setting. A label of
     * a grouping is the name of a column.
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
        for (String set : List.of("", "SET unmapped_fields=\"nullify\"; ")) {
            String promql = set + "PROMQL index=metrics step=5m ";
            LogicalPlan plan = flat().addIndex(metrics).statement(promql + "cpu{labels.zone=\"a\"}");
            assertThat(set, mapOf(singleRead(plan)).name(), equalTo("labels"));
            assertThat(set, relationFields(plan, "metrics"), not(hasItem("labels.zone")));
            assertThat(set, reads(flat().addIndex(metrics).statement(promql + "sum by (labels.zone) (cpu)")), empty());
        }
        // Without the setting the label is nullified
        LogicalPlan plan = analyzer().minimumTransportVersion(TransportVersion.current())
            .addIndex(metrics)
            .statement("SET unmapped_fields=\"nullify\"; PROMQL index=metrics step=5m cpu{labels.zone=\"a\"}");
        assertThat(reads(plan), empty());
        assertThat(relationFields(plan, "metrics"), hasItem("labels.zone"));
    }

    /**
     * A renaming sees the renamings before it, also for whether a name is a child: [a] is the map where [a.host] is renamed, so
     * the name is a child. Before [a] is the map, the name is under no map and {@code unmapped_fields} decides.
     */
    public void testRenamingsSeeTheRenamingsBeforeThem() {
        for (String set : MODES) {
            flat().statementError(set + "FROM flat | RENAME attrs AS a, a.host AS h", containsString("Unknown column [a.host]"));
        }
        flat().error("FROM flat | RENAME a.host AS h, attrs AS a", containsString("Unknown column [a.host]"));
        for (String mode : List.of("nullify", "load")) {
            LogicalPlan plan = flat().statement("SET unmapped_fields=\"" + mode + "\"; FROM flat | RENAME a.host AS h, attrs AS a");
            assertThat(mode, reads(plan), empty());
            assertThat(mode, relationFields(plan, "flat"), hasItem("a.host"));
        }
    }

    /**
     * The same name is a child or not by where it is in the command: the first [a.host] is renamed before [a] is the map, so it is
     * an unmapped field, and the second one after, so it is a child, which a RENAME does not take.
     */
    public void testTheSameNameBeforeAndAfterTheRenamingOfAMap() {
        for (String mode : List.of("nullify", "load")) {
            flat().statementError(
                "SET unmapped_fields=\"" + mode + "\"; FROM keyed | RENAME attrs.host AS x, attrs AS a, a.host AS y",
                containsString("Unknown column [a.host]")
            );
        }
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
        assertThat(reads(plan).stream().map(ChildRead::path).toList(), containsInAnyOrder("zone", "host"));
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
        assertThat(((ChildRead) last.child()).path(), equalTo(pathOfTheLastGrouping));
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
        assertThat(reads(plan).stream().map(ChildRead::path).toList(), containsInAnyOrder("host.name", "host", "zone"));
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
            List<ChildRead> reads = reads(plan);
            assertThat(groupings, reads, hasSize(2));
            for (ChildRead read : reads) {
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

    /**
     * The copy of a grouping that an {@code INLINE STATS} has in its aggregates is the grouping also for {@code unmapped_fields}: the
     * name in it is a child of the map of the input, and neither nullified nor loaded, although the grouping has the name of the map.
     */
    public void testInlineStatsGroupingWithTheNameOfTheMapUnderUnmappedFields() {
        for (String mode : UNMAPPED_MODES) {
            LogicalPlan plan = flat().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM flat | INLINE STATS c = MAX(attrs) BY attrs = attrs.host"
            );
            List<ChildRead> reads = reads(plan);
            assertThat(mode, reads, hasSize(2));
            for (ChildRead read : reads) {
                assertThat(mode, mapOf(read).dataType(), equalTo(DataType.FLATTENED));
                assertThat(mode, read.path(), equalTo("host"));
            }
            assertThat(mode, relationFields(plan, "flat"), not(hasItem("attrs.host")));
        }
    }

    public void testTheMostSpecificMapAnswers() {
        LogicalPlan plan = flat().query("FROM maps | EVAL h = a.b.c");
        ChildRead read = singleRead(plan);
        assertThat(mapOf(read).name(), equalTo("a.b"));
        assertThat(read.path(), equalTo("c"));
        plan = flat().query("FROM maps | EVAL h = a.x.c");
        read = singleRead(plan);
        assertThat(mapOf(read).name(), equalTo("a"));
        assertThat(read.path(), equalTo("x.c"));
    }

    /**
     * The index of a {@code FROM} has a column for a key that the query names. That column is what the name means, in every
     * command.
     */
    public void testAKeyColumnOfTheIndexComesFirst() {
        for (String command : List.of("WHERE attrs.host == \"x\"", "EVAL h = attrs.host", "SORT attrs.host", "KEEP attrs.host")) {
            LogicalPlan plan = flat().query("FROM keyed | " + command);
            assertThat(command, reads(plan), empty());
        }
        // Another key of the same map, which has no column here, is read from the map
        assertThat(singleRead(flat().query("FROM keyed | EVAL z = attrs.zone")).path(), equalTo("zone"));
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
     * A name under a map is a child of it in every place, also where a command takes a column and no child: it is an unknown
     * column there and never an unmapped field.
     */
    public void testAChildInThePlaceOfAColumnIsNotUnmapped() {
        for (String set : MODES) {
            flat().statementError(set + "FROM flat | KEEP attrs.host", containsString("Unknown column [attrs.host]"));
        }
    }

    /**
     * An unmapped name in the same command, or in a command before it, does not make a child an unmapped field as well.
     */
    public void testAChildNextToAnUnmappedName() {
        for (String mode : List.of("nullify", "load")) {
            for (String query : List.of(
                "FROM flat | EVAL x = nope, a = attrs, h = a.host",
                "FROM flat | EVAL x = nope | EVAL a = attrs, h = a.host",
                "FROM flat | EVAL h = CONCAT(attrs.host, nope)",
                "FROM flat | WHERE attrs.host == nope",
                "FROM flat | SORT nope, attrs.host",
                "FROM flat | STATS v = VALUES(attrs.host) BY g = nope",
                "FROM flat | STATS c = COUNT(*) BY attrs.host, nope",
                "FROM flat | STATS c = COUNT(*) WHERE attrs.host == \"x\" BY nope",
                "FROM flat | INLINE STATS v = VALUES(attrs.host) BY g = nope",
                "FROM flat | RENAME attrs AS a, nope AS n | EVAL h = a.host",
                "FROM flat | MV_EXPAND nope | EVAL h = attrs.host",
                "FROM flat | FORK (WHERE nope IS NULL) (WHERE true) | EVAL h = attrs.host",
                "FROM plain | EVAL x = nope | LOOKUP JOIN lk ON id | EVAL h = attrs.host",
                "FROM plain | LOOKUP JOIN lk ON id | STATS v = VALUES(attrs.host) BY g = nope"
            )) {
                LogicalPlan plan = flat().statement("SET unmapped_fields=\"" + mode + "\"; " + query);
                assertThat(mode + ": " + query, reads(plan), hasSize(1));
                for (EsRelation relation : plan.collect(EsRelation.class)) {
                    assertThat(mode + ": " + query, Expressions.names(relation.output()), not(hasItem(containsString("host"))));
                }
            }
        }
    }

    /**
     * A join does not take a child in its {@code ON}. A name there that is the child of a map of either side is an unknown column
     * in every mode of {@code unmapped_fields}.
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
            for (String set : MODES) {
                flat().statementError(set + query, containsString("Unknown column [attrs.host]"));
            }
        }
    }

    /**
     * A child is only read when the {@link Configuration} has flattened keys enabled, which a query has behind the feature flag.
     */
    public void testNoChildrenWithoutFlattenedKeys() {
        withoutFlattenedKeys().error("FROM flat | WHERE attrs.host == \"x\"", containsString("Unknown column [attrs.host]"));
    }

    /**
     * Without flattened keys enabled, a name under a map is unmapped like any other name.
     */
    public void testANameUnderAMapIsUnmappedWithoutFlattenedKeys() {
        for (String mode : List.of("nullify", "load")) {
            LogicalPlan plan = withoutFlattenedKeys().statement(
                "SET unmapped_fields=\"" + mode + "\"; FROM flat | RENAME attrs AS a | KEEP a.host"
            );
            assertThat(mode, Expressions.names(plan.output()), contains("a.host"));
            assertThat(mode, reads(plan), empty());
        }
    }

    /** The version supports child reads, so that only the configuration decides. */
    private static TestAnalyzer withoutFlattenedKeys() {
        return analyzer().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(false))
            .minimumTransportVersion(TransportVersion.current())
            .addIndex(flatIndex());
    }

    /**
     * A branch of a union, of a view or of a {@code FORK} that lacks a column of a sibling answers the name of that column like any
     * other name: a map-like column of the branch that has such a child is read, in every mode of {@code unmapped_fields}, and
     * nothing of that name is loaded or nullified in the branch.
     */
    public void testABranchAnswersTheColumnOfASiblingFromItsMap() {
        for (String query : List.of(
            "FROM kw, (FROM flat) | KEEP attrs.host",
            "FROM (FROM kw), (FROM flat) | EVAL h = attrs.host | KEEP h",
            "FROM (FROM flat), (FROM kw) | WHERE attrs.host == \"x\" | KEEP attrs.host",
            "FROM (FROM kw), (FROM flat), (FROM plain) | KEEP attrs.host",
            // a view is a branch like any other: the child of its map is no unmapped field, so its own setting does not matter
            "FROM kw, v | KEEP attrs.host",
            "FROM v, kw | WHERE attrs.host == \"x\" | KEEP attrs.host",
            "FROM flat | FORK (EVAL attrs.host = \"x\") (WHERE true) | KEEP attrs.host"
        )) {
            for (String set : MODES) {
                String statement = set + query;
                LogicalPlan plan = branches().statement(statement);
                assertThat(statement, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
                assertThat(statement, branchReads(plan), contains("flat"));
                assertThat(statement, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            }
        }
    }

    /**
     * Only a map of the branch itself answers: after {@code RENAME attrs AS a} the branch has no {@code attrs}, so the name is under
     * no map there, and the branch contributes nulls or, under {@code load_all}, loads the field.
     */
    public void testABranchWithoutTheMapDoesNotReadAChild() {
        for (String set : MODES) {
            LogicalPlan plan = branches().statement(set + "FROM kw, (FROM flat | RENAME attrs AS a) | KEEP attrs.host");
            assertThat(set, reads(plan), empty());
            assertThat(set, fieldsOfAll(plan, "flat").contains("attrs.host"), equalTo(set.contains("load_all")));
        }
    }

    /**
     * The child is a column of the branch then, and is treated as one: a sibling that has the column with another type makes it a
     * column that cannot be used in a union, and an error in a {@code FORK}.
     */
    public void testAChildOfABranchWithAnotherTypeThanTheColumnOfASibling() {
        for (String set : MODES) {
            for (String query : List.of("FROM kwint, (FROM flat) | KEEP attrs.host", "FROM (FROM flat), (FROM kwint) | KEEP attrs.host")) {
                LogicalPlan plan = branches().statement(set + query);
                assertThat(set + query, EsqlTestUtils.singleValue(plan.output()), instanceOf(UnsupportedAttribute.class));
                assertThat(set + query, branchReads(plan), contains("flat"));
            }
            branches().statementError(
                set + "FROM kwint, (FROM flat) | WHERE attrs.host > 1",
                containsString("Column [attrs.host] has conflicting data types in subqueries: [integer, keyword]")
            );
            branches().statementError(
                set + "FROM flat | FORK (EVAL attrs.host = 1) (WHERE true) | KEEP attrs.host",
                containsString("Column [attrs.host] has conflicting data types in FORK branches: [KEYWORD] and [INTEGER]")
            );
        }
    }

    /**
     * A sibling in which the name is unmapped has a column of that name: of the null type under {@code nullify}, which is another
     * type than that of the child, and a keyword under {@code load}.
     */
    public void testAChildOfABranchNextToAnUnmappedFieldOfASibling() {
        String query = "FROM (FROM plain | WHERE attrs.host == \"x\"), (FROM flat) | KEEP attrs.host";
        branches().error(query, containsString("Unknown column [attrs.host]"));
        LogicalPlan plan = branches().statement("SET unmapped_fields=\"nullify\"; " + query);
        assertThat(EsqlTestUtils.singleValue(plan.output()), instanceOf(UnsupportedAttribute.class));
        assertThat(branchReads(plan), contains("flat"));
        for (String mode : List.of("load", "load_all")) {
            plan = branches().statement("SET unmapped_fields=\"" + mode + "\"; " + query);
            assertThat(mode, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
            assertThat(mode, branchReads(plan), contains("flat"));
            assertThat(mode, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            assertThat(mode, fieldsOfAll(plan, "plain"), hasItem("attrs.host"));
        }

        // In a FORK the unmapped field of one branch is not copied into the branch that has the map
        query = "FROM flat | FORK (WHERE attrs.host == \"x\") (DROP attrs | WHERE attrs.host == \"y\") | KEEP attrs.host";
        branches().statementError(
            "SET unmapped_fields=\"nullify\"; " + query,
            containsString("Column [attrs.host] has conflicting data types in FORK branches: [KEYWORD] and [NULL]")
        );
        for (String mode : List.of("load", "load_all")) {
            plan = branches().statement("SET unmapped_fields=\"" + mode + "\"; " + query);
            assertThat(mode, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
            // the first branch reads the child where it is written and for the column of the FORK
            assertThat(mode, branchReads(plan), contains("flat"));
            List<List<String>> relations = plan.collect(EsRelation.class).stream().map(r -> Expressions.names(r.output())).toList();
            assertThat(mode, relations.stream().filter(fields -> fields.contains("attrs.host")).count(), equalTo(1L));
        }
    }

    /**
     * A {@code FORK} branch that drops the map and then names the child has an unmapped field of that name, also where it drops
     * that again. The branch that has the map reads the child for the column of the {@code FORK}, and nothing is loaded into it.
     */
    public void testAForkBranchThatDropsTheUnmappedFieldItNamed() {
        String query = "FROM flat | FORK (WHERE id > 1) (DROP attrs | EVAL z = attrs.host | DROP attrs.host)";
        branches().error(query, containsString("Unknown column [attrs.host]"));
        branches().statementError(
            "SET unmapped_fields=\"nullify\"; " + query,
            containsString("Column [attrs.host] has conflicting data types in FORK branches: [KEYWORD] and [NULL]")
        );
        for (String mode : List.of("load", "load_all")) {
            LogicalPlan plan = branches().statement("SET unmapped_fields=\"" + mode + "\"; " + query);
            assertThat(mode, Expressions.names(plan.output()), hasItem("attrs.host"));
            assertThat(mode, branchReads(plan), contains("flat"));
            List<List<String>> relations = plan.collect(EsRelation.class).stream().map(r -> Expressions.names(r.output())).toList();
            assertThat(mode, relations.stream().filter(fields -> fields.contains("attrs.host")).count(), equalTo(1L));
        }
    }

    /**
     * A name is not read backwards: a branch that has a column {@code attrs.host} and no {@code attrs} contributes nulls to the map
     * {@code attrs} of a sibling.
     */
    public void testAColumnOfABranchIsNoMapOfASibling() {
        for (String set : MODES) {
            LogicalPlan plan = branches().statement(set + "FROM (FROM flat), (FROM kw) | KEEP attrs, attrs.host");
            assertThat(set, Expressions.names(plan.output()), contains("attrs", "attrs.host"));
            assertThat(set, plan.output().getFirst().dataType(), equalTo(DataType.FLATTENED));
            assertThat(set, branchReads(plan), contains("flat"));
            assertThat(set, fieldsOfAll(plan, "kw"), not(hasItem("attrs")));
        }
    }

    /**
     * Without the setting a branch is not asked for a child.
     */
    public void testABranchIsNotAskedForAChildWithoutTheSetting() {
        for (String query : List.of(
            "FROM kw, (FROM flat) | KEEP attrs.host",
            "FROM kw, v | KEEP attrs.host",
            "FROM flat | FORK (EVAL attrs.host = \"x\") (WHERE true) | KEEP attrs.host"
        )) {
            for (String set : MODES) {
                TestAnalyzer analyzer = withBranches(analyzer().addIndex(flatIndex()).minimumTransportVersion(TransportVersion.current()));
                if (set.contains("load_all") && query.contains("v |") == false) {
                    // load_all loads the column of the sibling into a branch that is no view, which the verifier rejects under a
                    // flattened field
                    analyzer.statementError(set + query, containsString("Loading subfield [attrs.host] when parent [attrs] is of"));
                    continue;
                }
                LogicalPlan plan = analyzer.statement(set + query);
                assertThat(set + query, reads(plan), empty());
                assertThat(set + query, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            }
        }
    }

    /**
     * What a branch outputs decides what answers in it, and not what its index maps: a map that the branch dropped, did not keep or
     * overwrote answers nothing, so the name is unmapped in the branch. A map that a command of the branch passes on or adds, also
     * under another name or from a lookup index, is read above that command.
     */
    public void testTheOutputOfABranchDecidesWhatAnswers() {
        for (String set : MODES) {
            boolean loadAll = set.contains("load_all");
            LogicalPlan plan = branches().statement(set + "FROM kw, (FROM flat | DROP attrs) | KEEP attrs.host");
            assertThat(set, reads(plan), empty());
            assertThat(set, fieldsOfAll(plan, "flat").contains("attrs.host"), equalTo(loadAll));

            plan = branches().statement(set + "FROM kw, (FROM flat | EVAL attrs = \"s\") | KEEP attrs.host");
            assertThat(set, reads(plan), empty());
            assertThat(set, fieldsOfAll(plan, "flat").contains("attrs.host"), equalTo(loadAll));

            // nothing that is loaded would get past the KEEP
            plan = branches().statement(set + "FROM kw, (FROM flat | KEEP id) | KEEP attrs.host");
            assertThat(set, reads(plan), empty());
            assertThat(set, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

            for (String branch : List.of(
                "FROM flat | STATS c = COUNT(*) BY attrs",
                "FROM flat | MV_EXPAND attrs",
                "FROM plain | LOOKUP JOIN lk ON id",
                "FROM maps | RENAME a AS attrs"
            )) {
                plan = branches().statement(set + "FROM kw, (" + branch + ") | KEEP attrs.host");
                assertThat(set + branch, childrenRead(plan), contains("attrs/host"));
                assertThat(set + branch, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
                for (String index : List.of("flat", "plain", "maps")) {
                    assertThat(set + branch, fieldsOfAll(plan, index), not(hasItem("attrs.host")));
                }
            }
        }
    }

    public void testTheMostSpecificMapOfABranchAnswers() {
        for (String set : MODES) {
            LogicalPlan plan = branches().statement(set + "FROM kwabc, (FROM maps) | KEEP a.b.c");
            assertThat(set, childrenRead(plan), contains("a.b/c"));
            assertThat(set, fieldsOfAll(plan, "maps"), not(hasItem("a.b.c")));

            plan = branches().statement(set + "FROM kwdeep, (FROM flat) | KEEP attrs.host.name");
            assertThat(set, childrenRead(plan), contains("attrs/host.name"));
            assertThat(set, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host.name")));
        }
    }

    /**
     * A branch that has the column does not read the child: a column comes first.
     */
    public void testAColumnOfABranchComesBeforeItsMap() {
        for (String set : MODES) {
            for (String branch : List.of("FROM keyed", "FROM flat | EVAL attrs.host = \"e\"")) {
                LogicalPlan plan = branches().statement(set + "FROM kw, (" + branch + ") | KEEP attrs.host");
                assertThat(set + branch, reads(plan), empty());
                assertThat(set + branch, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
                assertThat(set + branch, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            }
        }
    }

    /**
     * A branch that has branches of its own answers through them: each of those that has the map reads the child.
     */
    public void testBranchesInsideABranchAnswer() {
        for (String set : MODES) {
            for (String branch : List.of("(FROM plain, (FROM flat))", "vv", "vu")) {
                LogicalPlan plan = branches().statement(set + "FROM kw, " + branch + " | KEEP attrs.host");
                assertThat(set + branch, childrenRead(plan), contains("attrs/host"));
                assertThat(set + branch, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
                assertThat(set + branch, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            }
            LogicalPlan plan = branches().statement(set + "FROM kw, (FROM flat | FORK (WHERE true) (WHERE false)) | KEEP attrs.host");
            assertThat(set, childrenRead(plan), contains("attrs/host", "attrs/host"));
            assertThat(set, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
        }
    }

    /**
     * A name above a union that no branch has as a column is the child of the map of the union, like after any other command, and
     * nothing is nullified or loaded in a branch.
     */
    public void testANameAboveAUnionThatNoBranchHasIsAChildOfItsMap() {
        for (String set : MODES) {
            LogicalPlan plan = branches().statement(set + "FROM (FROM flat), (FROM plain) | WHERE attrs.host == \"x\"");
            assertThat(set, childrenRead(plan), contains("attrs/host"));
            assertThat(set, Expressions.names(plan.output()), not(hasItem("attrs.host")));
            assertThat(set, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
            assertThat(set, fieldsOfAll(plan, "plain"), not(hasItem("attrs.host")));
        }
    }

    /**
     * A sibling column of the null type next to the child, in every mode: an error in a {@code FORK} and a column that cannot be
     * used in a union, also with a third branch that has the column as a keyword.
     */
    public void testAChildOfABranchNextToANullColumnOfASibling() {
        for (String set : MODES) {
            branches().statementError(
                set + "FROM flat | FORK (EVAL attrs.host = null) (WHERE true) | KEEP attrs.host",
                containsString("Column [attrs.host] has conflicting data types in FORK branches: [KEYWORD] and [NULL]")
            );
            LogicalPlan plan = branches().statement(
                set + "FROM (FROM plain | EVAL attrs.host = null), (FROM kw), (FROM flat) | KEEP attrs.host"
            );
            assertThat(set, EsqlTestUtils.singleValue(plan.output()), instanceOf(UnsupportedAttribute.class));
            assertThat(set, childrenRead(plan), contains("attrs/host"));
        }
    }

    /**
     * A sibling column that is a map itself, where the branch has only the map above it: the child of the branch is a keyword, which
     * is another type than that of the column, so nothing can be read under it after the union.
     */
    public void testAChildOfABranchWhereTheColumnOfASiblingIsAMap() {
        for (String set : MODES) {
            branches().statementError(
                set + "FROM maps, (FROM aonly) | WHERE a.b.c == \"x\"",
                containsString("Column [a.b] has conflicting data types in subqueries: [flattened, keyword]")
            );
            LogicalPlan plan = branches().statement(set + "FROM maps, (FROM aonly) | KEEP a.b");
            assertThat(set, EsqlTestUtils.singleValue(plan.output()), instanceOf(UnsupportedAttribute.class));
            assertThat(set, childrenRead(plan), contains("a/b"));
        }
    }

    /** {@link #flat()} with indices that map a name under {@code attrs} or {@code a} as a column, and views of {@code flat}. */
    private static TestAnalyzer branches() {
        return withBranches(flat());
    }

    private static TestAnalyzer withBranches(TestAnalyzer analyzer) {
        return analyzer.addIndex(index("kw", IndexMode.STANDARD, Map.of("attrs.host", field("attrs.host", DataType.KEYWORD))))
            .addIndex(index("kwint", IndexMode.STANDARD, Map.of("attrs.host", field("attrs.host", DataType.INTEGER))))
            .addIndex(
                index("plain", IndexMode.STANDARD, Map.of("id", field("id", DataType.INTEGER), "name", field("name", DataType.KEYWORD)))
            )
            .addIndex(index("kwabc", IndexMode.STANDARD, Map.of("a.b.c", field("a.b.c", DataType.KEYWORD))))
            .addIndex(index("kwdeep", IndexMode.STANDARD, Map.of("attrs.host.name", field("attrs.host.name", DataType.KEYWORD))))
            .addIndex(index("aonly", IndexMode.STANDARD, Map.of("a", field("a", DataType.FLATTENED))))
            .addView("v", "FROM flat")
            .addView("vv", "FROM v")
            .addView("vu", "FROM flat, (FROM plain)");
    }

    /** Each child that {@code plan} reads, as {@code map/path}. */
    private static List<String> childrenRead(LogicalPlan plan) {
        return reads(plan).stream().map(read -> mapOf(read).name() + "/" + read.path()).toList();
    }

    /** The index below each {@code EVAL} that reads a child under the name {@code attrs.host}: the branch that answers the name. */
    private static List<String> branchReads(LogicalPlan plan) {
        List<String> indices = new ArrayList<>();
        plan.forEachDown(Eval.class, eval -> {
            for (Alias field : eval.fields()) {
                if (field.name().equals("attrs.host") && field.child() instanceof ChildRead) {
                    indices.add(EsqlTestUtils.singleValue(eval.collect(EsRelation.class)).indexPattern());
                }
            }
        });
        return indices;
    }

    /** The names of the fields of every relation of {@code index} in {@code plan}. */
    private static List<String> fieldsOfAll(LogicalPlan plan, String index) {
        List<String> fields = new ArrayList<>();
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            if (relation.indexPattern().equals(index)) {
                fields.addAll(Expressions.names(relation.output()));
            }
        }
        return fields;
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
                    "keyed",
                    IndexMode.STANDARD,
                    Map.of(
                        "id",
                        field("id", DataType.INTEGER),
                        "attrs",
                        field("attrs", DataType.FLATTENED),
                        "attrs.host",
                        field("attrs.host", DataType.KEYWORD)
                    )
                )
            )
            .addIndex(
                index(
                    "maps",
                    IndexMode.STANDARD,
                    Map.of(
                        "id",
                        field("id", DataType.INTEGER),
                        "a",
                        field("a", DataType.FLATTENED),
                        "a.b",
                        field("a.b", DataType.FLATTENED)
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

    private static List<ChildRead> reads(LogicalPlan plan) {
        List<ChildRead> reads = new ArrayList<>();
        plan.forEachExpressionDown(ChildRead.class, reads::add);
        return reads;
    }

    private static ChildRead singleRead(LogicalPlan plan) {
        return EsqlTestUtils.singleValue(reads(plan));
    }

    /** The column that {@code read} reads a child from. */
    private static Attribute mapOf(ChildRead read) {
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
