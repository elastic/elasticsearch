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
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.CompactInvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
import static org.hamcrest.Matchers.startsWith;

/**
 * What a name under a map-like column means, see {@link ChildReads}: the
 * column of that name if there is one, else an expression that reads the child from the most specific map-like column in scope,
 * else an unmapped name.
 * <p>
 * The indices: {@code flat} maps {@code attrs} as {@code flattened}, {@code plain} has no {@code attrs}, and the lookup index
 * {@code lk} maps {@code attrs} as {@code flattened}. {@code conflicted} stands for two indices, of which one maps {@code attrs}
 * as {@code flattened} and the other as {@code keyword}.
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
     * <p>
     * TODO: the aggregate does not wait and reads from {@code a}. It has to read from the grouping {@code a.copy}.
     */
    public void testAnAggregateUnderAGroupingThatIsNotResolvedYet() {
        LogicalPlan plan = flat().statement(
            "SET unmapped_fields=\"nullify\"; FROM flat | RENAME attrs AS a | STATS v = VALUES(a.copy.host) BY a.copy = COALESCE(nope, a)"
        );
        ChildRead read = singleRead(plan);
        // TODO: should be [a.copy] and [host]
        assertThat(mapOf(read).name(), equalTo("a"));
        assertThat(read.path(), equalTo("copy.host"));
    }

    /**
     * Renaming a name to itself leaves it what it was, here an unmapped field that is no map, so the name under it is unmapped too.
     * <p>
     * TODO: the name under it stays an unknown column, as the renamed name counts as not resolved yet. Both have to be unmapped
     * fields of the index.
     */
    public void testANameUnderAnUnmappedNameThatIsRenamedToItself() {
        for (String mode : UNMAPPED_MODES) {
            String set = "SET unmapped_fields=\"" + mode + "\"; ";
            // TODO: should analyze, with [a] and [a.host] as fields of [plain]
            flat().statementError(set + "FROM plain | RENAME a AS a, a.host AS h", containsString("Unknown column [a.host]"));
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
     * What a name is under a name that is not resolved yet is not known, so it may be a child until then.
     */
    public void testANameUnderANameThatIsNotResolvedYetMayBeAChild() {
        UnresolvedAttribute name = new UnresolvedAttribute(Source.EMPTY, "a.host");
        Attribute map = new ReferenceAttribute(Source.EMPTY, "a", DataType.FLATTENED);
        Attribute keyword = new ReferenceAttribute(Source.EMPTY, "a", DataType.KEYWORD);
        assertThat(ChildReads.mayBeChild(name, List.of(map)), equalTo(true));
        assertThat(ChildReads.mayBeChild(name, List.of(keyword)), equalTo(false));
        assertThat(ChildReads.mayBeChild(name, List.of()), equalTo(false));
        assertThat(ChildReads.mayBeChild(name, List.of(new UnresolvedAttribute(Source.EMPTY, "a"))), equalTo(true));
        assertThat(ChildReads.mayBeChild(name, List.of(map, new UnresolvedAttribute(Source.EMPTY, "a.host"))), equalTo(true));
        // A column of that name comes first
        assertThat(
            ChildReads.mayBeChild(name, List.of(map, new ReferenceAttribute(Source.EMPTY, "a.host", DataType.KEYWORD))),
            equalTo(false)
        );
        assertThat(ChildReads.mapColumn(name, List.of(new UnresolvedAttribute(Source.EMPTY, "a"))), equalTo(null));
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
     * A column that is a map in some indices and of another type in others is no map while its types conflict. It still answers a
     * name under it, so that the name means the same once the column becomes a map: the name is as unusable as the column, in
     * every mode of {@code unmapped_fields}. It is not nullified and not loaded from {@code _source}.
     */
    public void testANameUnderAMapWithATypeConflictIsAnError() {
        for (String command : List.of(
            "WHERE attrs.host == \"x\"",
            "EVAL h = attrs.host",
            "EVAL h = attrs.host::keyword",
            "EVAL h = attrs.a.b",
            "SORT attrs.host",
            "STATS c = COUNT(*) BY attrs.host",
            "STATS c = COUNT(*) BY h = attrs.host",
            "STATS c = COUNT(attrs.host)",
            "STATS c = COUNT(*) WHERE attrs.host == \"x\"",
            "INLINE STATS c = COUNT(*) BY attrs.host",
            "DISSECT attrs.host \"%{a}-%{b}\"",
            "LIMIT 1 BY attrs.host",
            "CHANGE_POINT id ON id BY attrs.host",
            "FORK (WHERE attrs.host == \"x\") (WHERE true)",
            "FORK (WHERE id > 1) (WHERE true) | EVAL h = attrs.host",
            "WHERE id IN (FROM plain | KEEP id) AND attrs.host == \"x\""
        )) {
            assertTypeConflict("FROM conflicted | " + command, "attrs");
        }
        // The column is unmapped in a third index
        assertTypeConflict("FROM conflicted_and_unmapped | EVAL h = attrs.host", "attrs");
        // Every use of the name is the same use of the column, so the conflict is reported once
        assertTypeConflict("FROM conflicted | WHERE attrs.host == \"x\" AND attrs.host != \"y\"", "attrs");
        assertTypeConflict("FROM conflicted | EVAL h = attrs.host, g = attrs.host, z = attrs.zone", "attrs");
        // The column is gone, and the conflicted column above it is not
        assertTypeConflict("FROM conflicted_keyed | KEEP attrs | EVAL h = attrs.host", "attrs");
        // Through a view
        for (String set : MODES) {
            flat().addView("v", "FROM conflicted")
                .statementError(
                    set + "FROM v | EVAL h = attrs.host",
                    allOf(startsWith("Found 1 problem"), containsString(conflict("attrs")))
                );
        }
    }

    /**
     * An aggregate that names a grouping waits for the grouping to resolve, which one under a type conflict never does. Without
     * {@code unmapped_fields} the name in the aggregate is reported as unknown next to the conflict, as it is for a grouping by an
     * unsupported column.
     */
    public void testAnAggregateThatNamesAGroupingUnderATypeConflict() {
        String stats = " | STATS c = COUNT(*), m = MAX(attrs.host) BY attrs.host";
        flat().error(
            "FROM conflicted" + stats,
            allOf(startsWith("Found 2 problems"), containsString(conflict("attrs")), containsString("Unknown column [attrs.host]"))
        );
        flat().error(
            "FROM unsupported | STATS c = COUNT(*), m = MAX(attrs) BY attrs",
            allOf(
                startsWith("Found 2 problems"),
                containsString("Cannot use field [attrs] with unsupported type [flattened]"),
                containsString("Unknown column [attrs]")
            )
        );
        for (String mode : List.of("nullify", "load")) {
            flat().statementError(
                "SET unmapped_fields=\"" + mode + "\"; FROM conflicted" + stats,
                allOf(startsWith("Found 1 problem"), containsString(conflict("attrs")))
            );
        }
    }

    /**
     * The index resolver gives a name that the query uses under a {@code flattened} field a column, also in indices of which
     * another maps the field as a {@code keyword}. That column comes first, and only where it is gone the conflict of the field
     * above it counts.
     */
    public void testAKeyColumnOfTheIndexResolverComesBeforeATypeConflict() {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(List.of(indexWithAttrs("flat", "flattened"), indexWithAttrs("kw", "keyword")))
            .build();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "fk",
            false,
            new IndexResolver.FieldsInfo(
                caps,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                new IndexResolver.NamedFields(Set.of("attrs.bar"), Set.of()),
                false
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );
        assertThat(resolution.get().mapping().get("attrs"), instanceOf(CompactInvalidMappedField.class));
        for (String set : MODES) {
            LogicalPlan plan = flat().addIndex("fk", resolution).statement(set + "FROM fk | EVAL h = attrs.bar | KEEP h");
            assertThat(set, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
            assertThat(set, reads(plan), empty());
            flat().addIndex("fk", resolution)
                .statementError(
                    set + "FROM fk | KEEP attrs | EVAL h = attrs.bar",
                    allOf(startsWith("Found 1 problem"), containsString(conflict("attrs")))
                );
        }
    }

    private static FieldCapabilitiesIndexResponse indexWithAttrs(String index, String type) {
        Map<String, IndexFieldCapabilities> fields = Map.of("attrs", new IndexFieldCapabilitiesBuilder("attrs", type).build());
        return new FieldCapabilitiesIndexResponse(index, index, fields, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    /**
     * A {@code FORK} whose branches give a column a map-like type and another fails with the conflict of its branches, unless
     * the first branch has the other type and {@code unmapped_fields} is not set: then the column is no map.
     */
    public void testANameUnderAColumnWithATypeConflictAcrossForkBranches() {
        String conflict = "Column [attrs] has conflicting data types in FORK branches";
        for (String set : MODES) {
            flat().statementError(
                set + "FROM flat | FORK (WHERE true) (EVAL attrs = \"x\") | EVAL h = attrs.host",
                allOf(startsWith("Found 1 problem"), containsString(conflict))
            );
        }
        String otherTypeFirst = "FROM flat | FORK (EVAL attrs = \"x\") (WHERE true) | EVAL h = attrs.host";
        flat().error(otherTypeFirst, allOf(startsWith("Found 1 problem"), containsString("Unknown column [attrs.host]")));
        for (String mode : List.of("nullify", "load")) {
            flat().statementError(
                "SET unmapped_fields=\"" + mode + "\"; " + otherTypeFirst,
                allOf(startsWith("Found 1 problem"), containsString(conflict))
            );
        }
    }

    /**
     * A name in the place of a column is no child, see {@link #testCommandsThatTakeColumnsDoNotTakeAChild}, so the conflict of the
     * column above it does not matter there: {@code unmapped_fields} decides.
     */
    public void testANameInThePlaceOfAColumnUnderATypeConflictIsUnmapped() {
        for (String command : List.of(
            "KEEP attrs.host",
            "DROP attrs.host",
            "RENAME attrs.host AS h",
            "MV_EXPAND attrs.host",
            "LOOKUP JOIN lk_host ON attrs.host",
            "LOOKUP JOIN lk_name ON attrs.host == lname"
        )) {
            flat().error("FROM conflicted | " + command, containsString("Unknown column [attrs.host]"));
            for (String mode : List.of("nullify", "load")) {
                LogicalPlan plan = flat().statement("SET unmapped_fields=\"" + mode + "\"; FROM conflicted | " + command);
                assertThat(mode + ": " + command, relationFields(plan, "conflicted"), hasItem("attrs.host"));
            }
        }
        flat().error("FROM conflicted | KEEP attrs.*", containsString("No matches found for pattern [attrs.*]"));
    }

    /**
     * Only the column in scope counts. Once a cast settled the type, or another column took the name, or the column is gone,
     * there is no conflict and no map, and the name is unmapped.
     */
    public void testAColumnThatHidesATypeConflictIsNoMap() {
        for (String before : List.of(
            "EVAL attrs = attrs::keyword | EVAL h = attrs.host",
            "EVAL attrs = \"x\" | EVAL h = attrs.host",
            "EVAL attrs = \"x\", h = attrs.host",
            "DROP attrs | EVAL h = attrs.host"
        )) {
            assertUnmapped("FROM conflicted | " + before + " | KEEP h", "attrs.host");
        }
        // A STATS and a KEEP leave nothing to load the name from
        for (String set : MODES) {
            flat().statementError(
                set + "FROM conflicted | STATS attrs = COUNT(*) BY id | EVAL h = attrs.host",
                containsString("Unknown column [attrs.host]")
            );
            flat().statementError(set + "FROM conflicted | KEEP id | EVAL h = attrs.host", containsString("Unknown column [attrs.host]"));
        }
        // The map of a lookup index takes the place of the conflicted column
        for (String set : MODES) {
            LogicalPlan plan = flat().statement(set + "FROM conflicted | LOOKUP JOIN lk ON id | EVAL h = attrs.host");
            assertThat(set, mapOf(singleRead(plan)).dataType(), equalTo(DataType.FLATTENED));
        }
    }

    /**
     * A column of the name comes first, also under a column with a type conflict.
     */
    public void testAColumnOfThatNameComesBeforeATypeConflict() {
        for (String set : MODES) {
            for (String query : List.of(
                "FROM conflicted_keyed | EVAL h = attrs.host | KEEP h",
                "FROM conflicted | EVAL attrs.host = \"computed\" | EVAL h = attrs.host | KEEP h"
            )) {
                LogicalPlan plan = flat().statement(set + query);
                assertThat(set + query, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
                assertThat(set + query, reads(plan), empty());
            }
        }
        // Another name under the same column has no column
        assertTypeConflict("FROM conflicted_keyed | EVAL z = attrs.zone", "attrs");
    }

    /**
     * The most specific column answers, whether it is a map or has a type conflict.
     */
    public void testTheMostSpecificColumnAnswersWithATypeConflict() {
        // a is a map, and a.b has a type conflict
        assertTypeConflict("FROM mixed | EVAL h = a.b.c", "a.b");
        // c has a type conflict, and c.d is a map
        assertTypeConflict("FROM mixed | EVAL h = c.x", "c");
        for (String set : MODES) {
            ChildRead read = singleRead(flat().statement(set + "FROM mixed | EVAL h = a.x"));
            assertThat(set, mapOf(read).name(), equalTo("a"));
            read = singleRead(flat().statement(set + "FROM mixed | EVAL h = c.d.e"));
            assertThat(set, mapOf(read).name(), equalTo("c.d"));
        }
    }

    /**
     * A conflict between types of which none is map-like has nothing to do with children: the name is unmapped. So is a name
     * under a column of a single unsupported type, and under a column that is no map and unmapped in some indices.
     */
    public void testATypeConflictWithoutAMapIsNoMap() {
        assertUnmapped("FROM conflicted_no_map | EVAL h = attrs.host | KEEP h", "attrs.host");
        assertUnmapped("FROM unsupported | EVAL h = attrs.host | KEEP h", "attrs.host");
        assertUnmapped("FROM partially_unmapped_long | EVAL h = a.x | KEEP h", "a.x");
    }

    /**
     * A map that some indices do not map at all has no type conflict, and its child is read.
     */
    public void testAMapThatSomeIndicesDoNotMapIsAMap() {
        for (String set : MODES) {
            LogicalPlan plan = flat().statement(set + "FROM partially_unmapped | EVAL h = attrs.host");
            assertThat(set, mapOf(singleRead(plan)).name(), equalTo("attrs"));
        }
    }

    /**
     * An unsupported column that is a map in some indices is a type conflict too, with the error of that column.
     */
    public void testANameUnderAnUnsupportedColumnThatIsAMapInSomeIndicesIsAnError() {
        for (String set : MODES) {
            flat().statementError(
                set + "FROM unsupported_map | EVAL h = attrs.host",
                allOf(startsWith("Found 1 problem"), containsString("Cannot use field [attrs] with unsupported type [flattened,keyword]"))
            );
        }
    }

    /**
     * Subqueries whose types for a column conflict give the same error as a use of the column itself, whichever comes first.
     */
    public void testANameUnderAMapWithATypeConflictAcrossSubqueriesIsAnError() {
        for (String from : List.of("FROM flat, (FROM plain | EVAL attrs = name)", "FROM (FROM plain | EVAL attrs = name), (FROM flat)")) {
            for (String set : MODES) {
                for (String command : List.of(" | EVAL h = attrs.host", " | EVAL h = attrs", " | WHERE id > 0 | EVAL h = attrs.host")) {
                    flat().statementError(
                        set + from + command,
                        allOf(startsWith("Found 1 problem"), containsString("Column [attrs] has conflicting data types in subqueries"))
                    );
                }
            }
        }
    }

    /**
     * A {@code PROMQL} command always runs with {@code nullify}. A label matcher on a name under a column with a type conflict is
     * the error of the conflict and not an absent label. A label that is only grouped by is not read.
     */
    public void testALabelMatcherInPromqlUnderATypeConflictIsAnError() {
        String promql = "SET unmapped_fields=\"nullify\"; PROMQL index=metrics_conflicted step=5m ";
        for (String matcher : List.of("labels.zone=\"a\"", "labels.zone!=\"a\"", "labels.zone=~\"a.*\"", "labels.zone=\"\"")) {
            flat().statementError(
                promql + "cpu{" + matcher + "}",
                allOf(startsWith("Found 1 problem"), containsString(conflict("labels")))
            );
        }
        assertThat(Expressions.names(flat().statement(promql + "sum by (labels.zone) (cpu)").output()), hasItem("step"));
        assertThat(Expressions.names(flat().statement(promql + "cpu").output()), hasItem("cpu"));
    }

    /**
     * Without the setting a name under a column with a type conflict is unmapped like any other name.
     */
    public void testANameUnderAMapWithATypeConflictIsUnmappedWithoutTheSetting() {
        TestAnalyzer off = indices(analyzer().minimumTransportVersion(TransportVersion.current()));
        off.error("FROM conflicted | EVAL h = attrs.host", containsString("Unknown column [attrs.host]"));
        LogicalPlan plan = off.statement("SET unmapped_fields=\"nullify\"; FROM conflicted | EVAL h = attrs.host | KEEP h");
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));
        off.statementError(
            "SET unmapped_fields=\"load\"; FROM conflicted | EVAL h = attrs.host | KEEP h",
            containsString("Loading subfield [attrs.host] when parent [attrs] is of flattened field type is not supported")
        );
    }

    /** The error of a use of the column {@code column}, whose types conflict. */
    private static String conflict(String column) {
        return "Cannot use field [" + column + "] due to ambiguities being mapped as";
    }

    /** {@code query} fails in every mode with only the error of the type conflict of {@code column}. */
    private static void assertTypeConflict(String query, String column) {
        for (String set : MODES) {
            flat().statementError(set + query, allOf(startsWith("Found 1 problem"), containsString(conflict(column))));
        }
    }

    /**
     * {@code name} is unmapped in {@code query}, which keeps a single column computed from it: an unknown column, a {@code null}
     * under {@code nullify}, and loaded as a {@code keyword} under {@code load}.
     */
    private static void assertUnmapped(String query, String name) {
        flat().error(query, containsString("Unknown column [" + name + "]"));
        LogicalPlan plan = flat().statement("SET unmapped_fields=\"nullify\"; " + query);
        assertThat(query, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));
        assertThat(query, reads(plan), empty());
        plan = flat().statement("SET unmapped_fields=\"load\"; " + query);
        assertThat(query, EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.KEYWORD));
        assertThat(query, reads(plan), empty());
    }

    private static TestAnalyzer flat() {
        return indices(
            analyzer().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(true)).minimumTransportVersion(TransportVersion.current())
        );
    }

    private static TestAnalyzer indices(TestAnalyzer analyzer) {
        return analyzer.addIndex(flatIndex())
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
            .addIndex(withId("conflicted", Map.of("attrs", conflicted("attrs", "flattened", "keyword"))))
            .addIndex(
                withId(
                    "conflicted_keyed",
                    Map.of("attrs", conflicted("attrs", "flattened", "keyword"), "attrs.host", field("attrs.host", DataType.KEYWORD))
                )
            )
            .addIndex(
                withId(
                    "conflicted_and_unmapped",
                    Map.of(
                        "attrs",
                        InvalidMappedField.potentiallyUnmapped("attrs", Map.of("flattened", Set.of("one"), "long", Set.of("other")))
                    )
                )
            )
            .addIndex(withId("conflicted_no_map", Map.of("attrs", conflicted("attrs", "long", "keyword"))))
            .addIndex(
                withId(
                    "mixed",
                    Map.of(
                        "a",
                        field("a", DataType.FLATTENED),
                        "a.b",
                        conflicted("a.b", "flattened", "keyword"),
                        "c",
                        conflicted("c", "flattened", "keyword"),
                        "c.d",
                        field("c.d", DataType.FLATTENED)
                    )
                )
            )
            .addIndex(
                withId(
                    "partially_unmapped",
                    Map.of("attrs", new PotentiallyUnmappedSingleTypeEsField(field("attrs", DataType.FLATTENED), Set.of("one")))
                )
            )
            .addIndex(
                withId(
                    "partially_unmapped_long",
                    Map.of("a", new PotentiallyUnmappedSingleTypeEsField(field("a", DataType.LONG), Set.of("one")))
                )
            )
            .addIndex(withId("unsupported", Map.of("attrs", new UnsupportedEsField("attrs", List.of("flattened")))))
            .addIndex(withId("unsupported_map", Map.of("attrs", new UnsupportedEsField("attrs", List.of("flattened", "keyword")))))
            .addIndex(
                new EsIndex(
                    "metrics_conflicted",
                    Map.of(
                        "@timestamp",
                        field("@timestamp", DataType.DATETIME),
                        "cpu",
                        new EsField("cpu", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.METRIC),
                        "labels",
                        conflicted("labels", "flattened", "keyword")
                    ),
                    Map.of("metrics_conflicted", new IndexProperties(IndexMode.TIME_SERIES, 0)),
                    Map.of(),
                    Map.of()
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

    /** An index with an {@code id} and {@code fields}. */
    private static EsIndex withId(String name, Map<String, EsField> fields) {
        Map<String, EsField> all = new LinkedHashMap<>(fields);
        all.put("id", field("id", DataType.INTEGER));
        return index(name, IndexMode.STANDARD, all);
    }

    /** A field that one index maps as {@code oneType} and another as {@code otherType}. */
    private static EsField conflicted(String name, String oneType, String otherType) {
        return new InvalidMappedField(name, Map.of(oneType, Set.of("one"), otherType, Set.of("other")));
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
