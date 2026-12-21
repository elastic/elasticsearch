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
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * How a name under a map-like column, see {@link ChildReads}, and a name under a nested field live next to each other.
 * {@code NESTED_EXPAND} makes the children of a nested field columns, so a name under one of them that is map-like is read like
 * under any other column. {@code NESTED_ANY} binds the names in it to the nested field itself, before any column is looked up.
 * The nested field is a column as well, of the type {@code nested}: it is no map, and no name is read from it.
 * <p>
 * The indices: {@code nf} has a {@code flattened} {@code attrs} and a nested {@code items} with {@code sku}, {@code qty} and a
 * {@code flattened} {@code attrs} of its own. {@code nfk} is the same, resolved as for a query that names the keys
 * {@code items.attrs.host} and {@code attrs.host}, which the index resolver makes fields. {@code mixed} maps {@code items} as nested
 * in one index and as {@code flattened} in another, {@code amix} maps {@code a} as {@code flattened} in one index and has a nested
 * {@code a.items} in another, and {@code aflat} only has the {@code flattened} {@code a}. The lookup index {@code lk_items} has a
 * {@code flattened} {@code items}.
 */
public class ChildReadsNestedTests extends ESTestCase {

    private static final List<String> MODES = List.of(
        "",
        "SET unmapped_fields=\"nullify\"; ",
        "SET unmapped_fields=\"load\"; ",
        "SET unmapped_fields=\"load_all\"; "
    );
    /** {@code load_all} does not support {@code NESTED_EXPAND}. */
    private static final List<String> MODES_OF_NESTED_EXPAND = MODES.subList(0, 3);

    @Before
    public void requireCapability() {
        assumeTrue("needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    /** The queries have no {@code LIMIT}, and the warning about the default one is not what these tests are about. */
    @Override
    protected boolean enableWarningsCheck() {
        return false;
    }

    /**
     * Without a map-like column in scope, a query over nested fields is analyzed to the same plan, or fails with the same error,
     * with and without the setting, in every mode of {@code unmapped_fields}. This includes a name under the nested path that is not
     * mapped, and a name under the column of the nested field itself, also once that column has another name: the column has the
     * type {@code nested} and is no map, so the name is unmapped, as without the setting.
     */
    public void testNestedQueriesWithoutAMapAreTheSameWithAndWithoutTheSetting() {
        for (String query : List.of(
            "FROM ne | NESTED_EXPAND items | WHERE items.qty > 1 | KEEP id, items.sku",
            "FROM ne | NESTED_EXPAND items | EVAL x = items.qty + 1 | STATS s = SUM(x) BY items.sku",
            "FROM ne | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id",
            "FROM ne | NESTED_EXPAND items | EVAL u = items.nope | KEEP id, u",
            "FROM ne | EVAL u = items.nope | NESTED_EXPAND items | KEEP id, u",
            "FROM ne | NESTED_EXPAND items | STATS c = COUNT(*) BY items.nope",
            "FROM ne | NESTED_EXPAND items | KEEP items.nope",
            "FROM ne | NESTED_EXPAND items.nope",
            "FROM ne | NESTED_EXPAND items.sku",
            "FROM ne | WHERE NESTED_ANY(items, items.qty > 1) | KEEP id",
            "FROM ne | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit",
            "FROM ne | WHERE NESTED_ANY(items.nope == \"a\") | KEEP id",
            "FROM ne | WHERE NESTED_ANY(nope, nope.x == \"a\") | KEEP id",
            "FROM ne | WHERE NESTED_ANY(items.sku == id) | KEEP id",
            "FROM ne | WHERE items.sku == \"a\" | KEEP id",
            "FROM ne | EVAL u = items.nope, c = items | KEEP id, u, c",
            "FROM ne | RENAME items AS it | EVAL u = it.qty | KEEP id, u",
            "FROM ne | RENAME items AS it | WHERE NESTED_ANY(it.qty > 1) | KEEP id",
            "FROM ne | EVAL items = id | WHERE NESTED_ANY(items.qty > 1) | KEEP id",
            "FROM ne_rt | NESTED_EXPAND items | KEEP id, items.sku, items.calc"
        )) {
            for (String set : MODES) {
                String without = outcome(AnalyzerNestedExpandTests.nestedAnalyzer(TransportVersion.current()), false, set + query);
                String with = outcome(AnalyzerNestedExpandTests.nestedAnalyzer(TransportVersion.current()), true, set + query);
                assertThat(set + query, with, equalTo(without));
            }
        }
    }

    /**
     * {@code NESTED_EXPAND} makes the {@code flattened} child {@code items.attrs} a column of each expanded row. A name under it
     * that is no column is read from that column, so from the map of the row's nested document, wherever a command takes an
     * expression. It is not an unmapped field: nothing is nullified, and nothing is loaded from the {@code _source} of the parent.
     */
    public void testAChildOfAnExpandedMapIsRead() {
        for (String command : List.of(
            "WHERE items.attrs.zone == \"x\"",
            "EVAL z = items.attrs.zone",
            "SORT items.attrs.zone",
            "STATS c = COUNT(*) BY items.attrs.zone",
            "STATS v = VALUES(items.attrs.zone) BY id",
            "INLINE STATS v = VALUES(items.attrs.zone) BY id",
            "WHERE MATCH(items.attrs.zone, \"x\")"
        )) {
            for (String set : MODES_OF_NESTED_EXPAND) {
                String query = set + "FROM nf | NESTED_EXPAND items | " + command;
                LogicalPlan plan = nested().statement(query);
                ChildRead read = singleRead(plan);
                assertThat(query, read.path(), equalTo("zone"));
                assertThat(query, expand(plan).expanded(), hasItem(mapOf(read)));
                assertThat(query, mapOf(read).name(), equalTo("items.attrs"));
                assertThat(query, relationFields(plan, "nf"), containsInAnyOrder("id", "attrs", "items"));
            }
        }
        // Under another name, the expanded map is read like any other map that was renamed
        for (String set : MODES_OF_NESTED_EXPAND) {
            LogicalPlan plan = nested().statement(set + "FROM nf | NESTED_EXPAND items | RENAME items.attrs AS a | WHERE a.zone:\"x\"");
            assertThat(set, mapOf(singleRead(plan)).name(), equalTo("a"));
            assertThat(set, relationFields(plan, "nf"), containsInAnyOrder("id", "attrs", "items"));
        }
        // The map of the parent and the map of the nested document are two columns, and each answers for the names under it
        LogicalPlan plan = nested().query("FROM nf | NESTED_EXPAND items | EVAL p = attrs.zone, c = items.attrs.zone | KEEP p, c");
        assertThat(reads(plan).stream().map(read -> mapOf(read).name()).toList(), containsInAnyOrder("attrs", "items.attrs"));
    }

    /**
     * The index resolver makes a key that the query names a field under the nested path, which {@code NESTED_EXPAND} expands like
     * any other child. That column is what the name means; another key of the same map is read from the expanded map.
     */
    public void testAKeyColumnOfAnExpandedMapComesFirst() {
        LogicalPlan plan = nested().query(
            "FROM nfk | NESTED_EXPAND items | WHERE MATCH(items.attrs.host, \"x\") | EVAL h = items.attrs.host, z = items.attrs.zone"
        );
        assertThat(Expressions.names(expand(plan).expanded()), hasItem("items.attrs.host"));
        ChildRead read = singleRead(plan);
        assertThat(mapOf(read).name(), equalTo("items.attrs"));
        assertThat(read.path(), equalTo("zone"));
    }

    /**
     * A command that takes the name of a column does not take a child of an expanded map either: the name is an unknown column
     * in every mode of {@code unmapped_fields}. A second {@code NESTED_EXPAND} is such a command.
     */
    public void testCommandsThatTakeColumnsDoNotTakeAChildOfAnExpandedMap() {
        for (String command : List.of(
            "KEEP items.attrs.zone",
            "DROP items.attrs.zone",
            "RENAME items.attrs.zone AS z",
            "MV_EXPAND items.attrs.zone",
            "NESTED_EXPAND items.attrs.zone"
        )) {
            for (String set : MODES) {
                nested().statementError(
                    set + "FROM nf | NESTED_EXPAND items | " + command,
                    containsString("Unknown column [items.attrs.zone]")
                );
            }
        }
    }

    /**
     * {@code NESTED_EXPAND} takes the name of a nested field. A name under a map is a child of the map there and so an unknown
     * column in every mode of {@code unmapped_fields}, never a field that is nullified or loaded. A map itself is no nested field,
     * and a map that has the name of the nested field replaces it.
     */
    public void testNestedExpandTakesNoChildAndNoMap() {
        for (String set : MODES) {
            nested().statementError(set + "FROM nf | NESTED_EXPAND attrs.zone", containsString("Unknown column [attrs.zone]"));
            nested().statementError(
                set + "FROM nf | RENAME attrs AS it | NESTED_EXPAND it.zone",
                containsString("Unknown column [it.zone]")
            );
            nested().statementError(set + "FROM aflat | NESTED_EXPAND a.items", containsString("Unknown column [a.items]"));
            nested().statementError(
                set + "FROM nf | NESTED_EXPAND attrs",
                containsString("NESTED_EXPAND requires a mapped nested field, not [attrs]")
            );
            nested().statementError(
                set + "FROM nf | NESTED_EXPAND items.attrs",
                containsString("NESTED_EXPAND requires a mapped nested field, not [items.attrs]")
            );
            for (String map : List.of("RENAME attrs AS items", "LOOKUP JOIN lk_items ON id")) {
                nested().statementError(
                    set + "FROM nf | " + map + " | NESTED_EXPAND items",
                    containsString("NESTED_EXPAND cannot use [items]: a column of that name replaces it here")
                );
            }
            nested().statementError(
                set + "FROM mixed | NESTED_EXPAND items",
                containsString("NESTED_EXPAND cannot read [items]: [items] is [nested] in [mixed_nested] but [flattened] in [mixed_flat]")
            );
        }
    }

    /**
     * Inside {@code NESTED_ANY} a name is bound to the nested field first: {@code a.items.qty} is the field of the nested documents
     * also when another index maps the prefix {@code a} of the nested path as a map.
     * <p>
     * The nested field is found through its column. A map that takes the name of that column takes the nested field away, so
     * {@code NESTED_ANY} fails whether or not the predicate names the path, with and without the setting: it does not go on to
     * read {@code items.qty} from the map. Outside {@code NESTED_ANY} the same name is a child of the map.
     */
    public void testNestedAnyBindsItsNamesToTheNestedFieldBeforeAMap() {
        for (String set : MODES) {
            for (String predicate : List.of("NESTED_ANY(a.items.qty > 1)", "NESTED_ANY(a.items, a.items.qty > 1)")) {
                LogicalPlan plan = nested().statement(set + "FROM amix | WHERE " + predicate);
                assertThat(set + predicate, reads(plan), empty());
                assertThat(set + predicate, predicate(plan).path(), equalTo("a.items"));
            }
            for (String map : List.of("RENAME attrs AS items", "EVAL items = attrs", "LOOKUP JOIN lk_items ON id")) {
                for (boolean readChildren : List.of(true, false)) {
                    TestAnalyzer analyzer = nestedMaps().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(readChildren))
                        .minimumTransportVersion(TransportVersion.current());
                    analyzer.statementError(
                        set + "FROM nf | " + map + " | WHERE NESTED_ANY(items.qty > 1)",
                        containsString("Unknown column [items.qty]")
                    );
                    analyzer.statementError(
                        set + "FROM nf | " + map + " | WHERE NESTED_ANY(items, items.qty > 1)",
                        containsString("NESTED_ANY cannot use [items]: a column of that name replaces it here")
                    );
                }
            }
        }
        ChildRead read = singleRead(nested().query("FROM nf | RENAME attrs AS items | WHERE items.qty == \"1\""));
        assertThat(mapOf(read).name(), equalTo("items"));
        assertThat(read.path(), equalTo("qty"));
    }

    /**
     * A name in {@code NESTED_ANY} that is no field of the nested documents is resolved like outside of it, so a name under a map
     * of the parent row is a child of that map. The predicate runs on the nested documents and cannot read a column of the parent,
     * so this fails in every mode of {@code unmapped_fields}, like for a name that is nullified or loaded.
     * <p>
     * TODO: the error names the map. It has to name what the query says, {@code attrs.zone}, as it does for an unmapped name.
     */
    public void testAChildOfAMapOfTheParentIsOutsideTheNestedScope() {
        for (String set : MODES) {
            for (String predicate : List.of(
                "NESTED_ANY(attrs.zone == \"x\")",
                "NESTED_ANY(items.qty > 1 AND attrs.zone == \"x\")",
                "NESTED_ANY(items, MATCH(attrs.zone, \"x\"))",
                "NESTED_ANY(items.sku == attrs.zone)"
            )) {
                // TODO: should be [attrs.zone]
                nested().statementError(set + "FROM nf | WHERE " + predicate, containsString("Field [attrs] is outside the nested scope"));
            }
            // A name under the nested path that is no nested field is a child of a map that has the name of the path
            for (String map : List.of("RENAME attrs AS items", "EVAL items = attrs", "LOOKUP JOIN lk_items ON id")) {
                for (String predicate : List.of("NESTED_ANY(items.nope == \"x\")", "NESTED_ANY(items.qty > 1 AND items.nope == \"x\")")) {
                    nested().statementError(
                        set + "FROM nf | " + map + " | WHERE " + predicate,
                        containsString("Field [items] is outside the nested scope")
                    );
                }
            }
            nested().statementError(
                set + "FROM mixed | WHERE NESTED_ANY(items.nope == \"x\")",
                containsString("Field [items] is outside the nested scope")
            );
            nested().statementError(
                set + "FROM amix | WHERE NESTED_ANY(a.items.nope == \"x\")",
                containsString("Field [a] is outside the nested scope")
            );
            // A map, or a child of one, is no nested collection
            nested().statementError(
                set + "FROM nf | WHERE NESTED_ANY(attrs, attrs.zone == \"x\")",
                containsString("NESTED_ANY requires a nested collection first, not [attrs]")
            );
            nested().statementError(
                set + "FROM aflat | WHERE NESTED_ANY(a.items, a.items.qty == \"1\")",
                containsString("NESTED_ANY requires a nested collection first, not [a.items]")
            );
        }
        // Without a map the name is unmapped, with and without the setting
        nested().error("FROM nf | WHERE NESTED_ANY(items.nope == \"x\")", containsString("Unknown column [items.nope]"));
        for (String set : MODES.subList(1, MODES.size())) {
            nested().statementError(
                set + "FROM nf | WHERE NESTED_ANY(items.nope == \"x\")",
                containsString("Field [items.nope] is outside the nested scope")
            );
        }
    }

    /**
     * Inside {@code NESTED_ANY}, a key of a map under the nested path is a field of the nested documents when the index resolver
     * made it one, which it does for the keys that the query names. No child is read then.
     * <p>
     * TODO: {@code NESTED_ANY} reads no child of a map under the nested path. A key that the index resolver did not make a field
     * is an unknown column, or outside the nested scope once it is nullified or loaded. As long as the keys that a query names are
     * fields of the index, a query cannot get there. Once they are not, {@code NESTED_ANY} has to read the child from the map of
     * each nested document itself: the map is no column of the parent row, so {@link ChildRead} cannot.
     */
    public void testAKeyOfAMapUnderTheNestedPathInsideNestedAny() {
        for (String set : MODES) {
            for (String predicate : List.of("NESTED_ANY(items.attrs.host == \"x\")", "NESTED_ANY(MATCH(items.attrs.host, \"x\"))")) {
                LogicalPlan plan = nested().statement(set + "FROM nfk | WHERE " + predicate);
                assertThat(set + predicate, reads(plan), empty());
                assertThat(set + predicate, predicate(plan).path(), equalTo("items"));
            }
        }
        for (String index : List.of("nf", "nfk")) {
            String query = "FROM " + index + " | WHERE NESTED_ANY(items.qty > 1 AND items.attrs.zone == \"x\")";
            // TODO: should analyze, and read [zone] from the [items.attrs] of each nested document
            nested().error(query, containsString("Unknown column [items.attrs.zone]"));
            for (String set : MODES.subList(1, MODES.size())) {
                nested().statementError(set + query, containsString("Field [items.attrs.zone] is outside the nested scope"));
            }
        }
    }

    /**
     * After {@code NESTED_EXPAND items}, a map can get the name {@code items}. The expanded children are columns and come first;
     * a name under {@code items} that is no column is a child of the map. Once an expanded column is dropped or renamed, its name
     * is a child of the map as well: a name is resolved where it is written. The map replaces the column of the nested field, which
     * the expansion keeps next to the expanded children.
     */
    public void testAnExpandedColumnComesBeforeAMapWithTheNameOfTheNestedPath() {
        String expanded = "FROM nf | NESTED_EXPAND items | RENAME attrs AS items | ";
        for (String set : MODES_OF_NESTED_EXPAND) {
            LogicalPlan plan = nested().statement(set + expanded + "EVAL q = items.qty, n = items.nope | KEEP q, n");
            assertThat(set, plan.output().stream().map(Attribute::dataType).toList(), contains(DataType.LONG, DataType.KEYWORD));
            ChildRead read = singleRead(plan);
            assertThat(set, mapOf(read).name(), equalTo("items"));
            assertThat(set, mapOf(read).dataType(), equalTo(DataType.FLATTENED));
            assertThat(set, read.path(), equalTo("nope"));
            assertThat(set, relationFields(plan, "nf"), containsInAnyOrder("id", "attrs", "items"));

            for (String gone : List.of("DROP items.qty", "RENAME items.qty AS q")) {
                read = singleRead(nested().statement(set + expanded + gone + " | EVAL z = items.qty"));
                assertThat(set + gone, mapOf(read).name(), equalTo("items"));
                assertThat(set + gone, read.path(), equalTo("qty"));
            }
        }
        for (String set : MODES) {
            nested().statementError(set + expanded + "KEEP items.qty, items.nope", containsString("Unknown column [items.nope]"));
        }
        // A pattern matches the map and the expanded columns, which are all columns
        LogicalPlan plan = nested().query(expanded + "KEEP items*");
        assertThat(Expressions.names(plan.output()), containsInAnyOrder("items", "items.attrs", "items.qty", "items.sku"));
    }

    /**
     * One index maps {@code a} as a map and another has the nested field {@code a.items}. After {@code NESTED_EXPAND a.items},
     * {@code a.items.qty} is the expanded column, and {@code a.items.nope}, which is no child of the nested field, is the child
     * {@code items.nope} of the map {@code a} of the parent row.
     * <p>
     * TODO: decide whether a name under an expanded nested path may be a child of a map of the parent row, which is repeated on
     * every expanded row, or has to be an unknown child of the nested field.
     */
    public void testANameUnderTheNestedPathAndUnderAMapOfAnotherIndex() {
        for (String set : MODES_OF_NESTED_EXPAND) {
            LogicalPlan plan = nested().statement(
                set + "FROM amix | NESTED_EXPAND a.items | EVAL q = a.items.qty, n = a.items.nope | KEEP q, n"
            );
            assertThat(set, plan.output().stream().map(Attribute::dataType).toList(), contains(DataType.LONG, DataType.KEYWORD));
            ChildRead read = singleRead(plan);
            assertThat(set, mapOf(read).name(), equalTo("a"));
            assertThat(set, read.path(), equalTo("items.nope"));
        }
        // Without NESTED_EXPAND the nested field of the other index is no column, and the map answers for its names too
        for (String set : MODES) {
            ChildRead read = singleRead(nested().statement(set + "FROM mixed | EVAL q = items.qty"));
            assertThat(set, mapOf(read).name(), equalTo("items"));
            assertThat(set, read.path(), equalTo("qty"));
        }
    }

    /**
     * The fields of the nested documents are in the output of the index under private names, for {@code NESTED_EXPAND} and
     * {@code NESTED_ANY} to bind to. They are no columns of the query, so one of them that is map-like is not a map that a
     * name can be read from, also when the query spells the private name.
     */
    public void testAMapInThePrivateNestedSchemaIsNoMapInScope() {
        for (String command : List.of("NESTED_EXPAND items", "WHERE NESTED_ANY(items.qty > 1)")) {
            nested().error(
                "FROM nf | " + command + " | EVAL x = `" + NestedScopeField.PREFIX + "items.attrs.zone`",
                containsString("Unknown column [" + NestedScopeField.PREFIX + "items.attrs.zone]")
            );
        }
        // Before the expansion the map under the nested path is no column: the name is unmapped
        nested().error("FROM nf | EVAL z = items.attrs.zone | NESTED_EXPAND items", containsString("Unknown column [items.attrs.zone]"));
        LogicalPlan plan = nested().statement(
            "SET unmapped_fields=\"nullify\"; FROM nf | EVAL z = items.attrs.zone | NESTED_EXPAND items | KEEP z"
        );
        assertThat(reads(plan), empty());
        assertThat(EsqlTestUtils.singleValue(plan.output()).dataType(), equalTo(DataType.NULL));
    }

    /**
     * The nested field is a column of the type {@code nested}. It is no map: a name under it is unmapped as without the setting,
     * also under another name of the column, and is never read from the column.
     */
    public void testTheColumnOfTheNestedFieldIsNoMap() {
        for (String query : List.of("FROM nf | EVAL q = items.qty | KEEP q", "FROM nf | RENAME items AS it | EVAL q = it.qty | KEEP q")) {
            nested().error(query, containsString("Unknown column [it"));
            for (String set : MODES.subList(1, 3)) {
                LogicalPlan plan = nested().statement(set + query);
                assertThat(set + query, reads(plan), empty());
                assertThat(
                    set + query,
                    EsqlTestUtils.singleValue(plan.output()).dataType(),
                    equalTo(set.contains("nullify") ? DataType.NULL : DataType.KEYWORD)
                );
            }
        }
        LogicalPlan plan = nested().query("FROM nf | NESTED_EXPAND items | KEEP items*");
        assertThat(Expressions.names(plan.output()), containsInAnyOrder("items", "items.attrs", "items.qty", "items.sku"));
        assertThat(reads(plan), empty());
    }

    /**
     * The analyzed plan of {@code statement} in full, without the ids of its attributes, or the message of the error it fails with.
     */
    private static String outcome(TestAnalyzer analyzer, boolean readChildren, String statement) {
        try {
            return analyzer.configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(readChildren))
                .minimumTransportVersion(TransportVersion.current())
                .statement(statement)
                .toString(Node.NodeStringFormat.FULL)
                .replaceAll("#\\d+", "");
        } catch (VerificationException e) {
            return e.getMessage();
        }
    }

    private static TestAnalyzer nested() {
        return nestedMaps().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(true))
            .minimumTransportVersion(TransportVersion.current());
    }

    /** The indices that the class comment describes, resolved from field caps with the private schema of the nested fields. */
    private static TestAnalyzer nestedMaps() {
        IndexFieldCapabilities[] nf = {
            field("id", "keyword"),
            field("attrs", "flattened"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.qty", "long"),
            field("items.attrs", "flattened") };
        return EsqlTestUtils.analyzer()
            .addIndex("nf", resolution("nf", Set.of(), index("nf", IndexMode.STANDARD, nf)))
            .addIndex("nfk", resolution("nfk", Set.of("items.attrs.host", "attrs.host"), index("nfk", IndexMode.STANDARD, nf)))
            .addIndex(
                "mixed",
                resolution(
                    "mixed",
                    Set.of(),
                    index("mixed_nested", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.qty", "long")),
                    index("mixed_flat", IndexMode.STANDARD, field("id", "keyword"), field("items", "flattened"))
                )
            )
            .addIndex(
                "amix",
                resolution(
                    "amix",
                    Set.of(),
                    index(
                        "amix_nested",
                        IndexMode.STANDARD,
                        field("id", "keyword"),
                        field("a", "object"),
                        field("a.items", "nested"),
                        field("a.items.qty", "long")
                    ),
                    index("amix_flat", IndexMode.STANDARD, field("id", "keyword"), field("a", "flattened"))
                )
            )
            .addIndex(
                "aflat",
                resolution("aflat", Set.of(), index("aflat", IndexMode.STANDARD, field("id", "keyword"), field("a", "flattened")))
            )
            .addLookupIndex(
                "lk_items",
                resolution("lk_items", Set.of(), index("lk_items", IndexMode.LOOKUP, field("id", "keyword"), field("items", "flattened")))
            );
    }

    /**
     * @param keyNames the names under a {@code flattened} field that the query names, which the index resolver makes fields
     */
    private static IndexResolution resolution(String pattern, Set<String> keyNames, FieldCapabilitiesIndexResponse... indices) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            pattern,
            false,
            new IndexResolver.FieldsInfo(
                caps,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                true,
                true,
                true,
                new IndexResolver.NamedFields(keyNames, Set.of()),
                true
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );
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

    private static NestedExpand expand(LogicalPlan plan) {
        return EsqlTestUtils.singleValue(plan.collect(NestedExpand.class));
    }

    private static NestedPredicate predicate(LogicalPlan plan) {
        List<NestedPredicate> predicates = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, predicates::add);
        return EsqlTestUtils.singleValue(predicates);
    }

    /** The fields of the index, without the private schema of its nested fields. */
    private static List<String> relationFields(LogicalPlan plan, String index) {
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            if (relation.indexPattern().equals(index)) {
                return Expressions.names(relation.output())
                    .stream()
                    .filter(name -> name.startsWith(NestedScopeField.PREFIX) == false)
                    .toList();
            }
        }
        throw new AssertionError("no relation [" + index + "] in\n" + plan);
    }
}
