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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MapEsField;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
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
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * Prototype: one internal {@code map} type, a list of structs. A {@code nested} field is a map whose field names are declared; a
 * {@code flattened} field is a map whose names come from the data, with the struct {@code <_key, _value>}. {@code NESTED_EXPAND}
 * gives one row per struct, its fields as columns, the same way for both.
 * <p>
 * {@code nf} has {@code id}, a flattened {@code attrs}, and a nested {@code items} with {@code sku} and {@code qty}.
 */
public class AnalyzerMapTypeTests extends AnalyzerTestCase {
    public AnalyzerMapTypeTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    // --- NESTED_EXPAND: one row per struct, the struct's fields as columns, for both kinds ---

    public void testExpandFlattenedGivesKeyAndValue() {
        NestedExpand expand = expand(consuming().statement("FROM nf | NESTED_EXPAND attrs"));
        assertThat(expand.path(), equalTo("attrs"));
        assertThat(names(expand.expanded()), contains("attrs._key", "attrs._value"));
        assertThat(types(expand.expanded()), contains(DataType.KEYWORD, DataType.KEYWORD));
    }

    public void testExpandNestedGivesDeclaredFields() {
        NestedExpand expand = expand(mapAnalyzer().statement("FROM nf | NESTED_EXPAND items"));
        assertThat(names(expand.expanded()), contains("items.qty", "items.sku"));
    }

    // --- The tenet: a renamed map expands the same way for both kinds ---

    public void testRenamedFlattenedExpands() {
        NestedExpand expand = expand(consuming().statement("FROM nf | RENAME attrs AS a | NESTED_EXPAND a"));
        assertThat(names(expand.expanded()), contains("a._key", "a._value"));
    }

    public void testRenamedNestedExpands() {
        NestedExpand expand = expand(mapAnalyzer().statement("FROM nf | RENAME items AS o | NESTED_EXPAND o"));
        assertThat(names(expand.expanded()), contains("o.qty", "o.sku"));
    }

    public void testCopiedFlattenedExpands() {
        NestedExpand expand = expand(consuming().statement("FROM nf | EVAL a = attrs | NESTED_EXPAND a"));
        assertThat(names(expand.expanded()), contains("a._key", "a._value"));
    }

    public void testCopiedNestedExpands() {
        NestedExpand expand = expand(mapAnalyzer().statement("FROM nf | EVAL o = items | NESTED_EXPAND o"));
        assertThat(names(expand.expanded()), contains("o.qty", "o.sku"));
    }

    /** A column with no struct schema is not a map, whatever its name. */
    public void testRenamedPlainColumnIsRefused() {
        mapAnalyzer().error("FROM nf | RENAME id AS a | NESTED_EXPAND a", containsString("NESTED_EXPAND requires a mapped nested field"));
    }

    // --- A flattened root holds a value; giving it a struct schema must not hide it or forbid reading it ---

    public void testFlattenedRootStaysAColumn() {
        LogicalPlan plan = mapAnalyzer().statement("FROM nf | NESTED_EXPAND items | KEEP id, attrs");
        assertThat(names(plan.output()), contains("id", "attrs"));
    }

    public void testFlattenedRootCanBeKeptByName() {
        LogicalPlan plan = mapAnalyzer().statement("FROM nf | NESTED_EXPAND items | KEEP attrs");
        assertThat(names(plan.output()), contains("attrs"));
    }

    public void testNestedRootStillCannotBeKeptByName() {
        consuming().error("FROM nf | NESTED_EXPAND attrs | KEEP items", containsString("is a nested collection [items]"));
    }

    // --- Consumption (pragma map_type): NESTED_EXPAND x removes x and every name under x, for both kinds ---

    public void testExpandConsumesFlattened() {
        consuming().error("FROM nf | NESTED_EXPAND attrs | KEEP attrs", containsString("Unknown column [attrs]"));
        consuming().error("FROM nf | NESTED_EXPAND attrs | KEEP attrs.color", containsString("Unknown column [attrs.color]"));
        LogicalPlan plan = consuming().statement("FROM nf | NESTED_EXPAND attrs | KEEP id, attrs._key, attrs._value");
        assertThat(names(plan.output()), contains("id", "attrs._key", "attrs._value"));
    }

    public void testExpandConsumesNested() {
        consuming().error("FROM nf | NESTED_EXPAND items | KEEP items", containsString("Unknown column [items]"));
        LogicalPlan plan = consuming().statement("FROM nf | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(names(plan.output()), contains("id", "items.sku"));
    }

    /**
     * REVIEW-5 S3, decided: consumption is by id, so a column the query made under the map's name is the query's own and stays,
     * for both kinds. (Before review 5 it went by name, and these were unknown columns.)
     */
    public void testExpandKeepsAUserColumnUnderTheName() {
        LogicalPlan flattened = consuming().statement("FROM nf | EVAL attrs.foo = 1 | NESTED_EXPAND attrs | KEEP attrs.foo, attrs._key");
        assertThat(names(flattened.output()), contains("attrs.foo", "attrs._key"));
        assertThat(types(flattened.output()), contains(DataType.INTEGER, DataType.KEYWORD));
        LogicalPlan nested = consuming().statement("FROM nf | EVAL items.foo = 1 | NESTED_EXPAND items | KEEP items.foo, items.sku");
        assertThat(names(nested.output()), contains("items.foo", "items.sku"));
        assertThat(types(nested.output()), contains(DataType.INTEGER, DataType.KEYWORD));
    }

    /** Projection is not consumption: without NESTED_EXPAND the collection stays. */
    public void testWithoutExpandTheCollectionStays() {
        LogicalPlan plan = consuming().statement("FROM nf | KEEP id, attrs");
        assertThat(names(plan.output()), contains("id", "attrs"));
    }

    /** With the pragma off a flattened field is not a map: NESTED_EXPAND refuses it with the base's error. */
    public void testWithoutThePragmaFlattenedDoesNotExpand() {
        mapAnalyzer().error("FROM nf | NESTED_EXPAND attrs", containsString("NESTED_EXPAND requires a mapped nested field, not [attrs]"));
        mapAnalyzer().error(
            "FROM nf | RENAME attrs AS a | NESTED_EXPAND a",
            containsString("NESTED_EXPAND requires a mapped nested field, not [a]")
        );
    }

    /** With the pragma off a flattened field has no struct schema, so {@code attrs._key} is not a name, as on the base. */
    public void testWithoutThePragmaFlattenedIsNoCollection() {
        // every node supports NESTED_ANY, so the error is about the name and not the version
        mapAnalyzer().minimumTransportVersion(TransportVersion.current())
            .error(
                "FROM nf | WHERE NESTED_ANY(attrs, attrs._key == \"host\")",
                containsString("Unknown column [attrs._key], did you mean [attrs]?")
            );
    }

    /** With the pragma off the nested collection outlives its expansion, as on the base. */
    public void testWithoutThePragmaNothingIsConsumed() {
        mapAnalyzer().error("FROM nf | NESTED_EXPAND items | KEEP items", containsString("is a nested collection [items]"));
        consuming().error("FROM nf | NESTED_EXPAND items | KEEP items", containsString("Unknown column [items]"));
    }

    // --- Projection without expansion (pragma map_type): x.name is the field's values across the row's structs, one multivalue ---

    public void testProjectNestedKnownColumn() {
        LogicalPlan plan = consuming().statement("FROM nf | KEEP id, items.sku");
        assertThat(names(plan.output()), contains("id", "items.sku"));
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.KEYWORD));
        StructFieldEsField projection = projection(plan, "items.sku");
        assertThat(projection.path(), equalTo("items"));
        assertThat(projection.field(), equalTo("sku"));
    }

    public void testProjectNestedTypedColumn() {
        LogicalPlan plan = consuming().statement("FROM nf | KEEP items.qty");
        assertThat(types(plan.output()), contains(DataType.LONG));
        assertThat(projection(plan, "items.qty").field(), equalTo("qty"));
    }

    /** A closed set: a name the struct does not declare is an unknown column. */
    public void testProjectNestedUnknownColumn() {
        consuming().error("FROM nf | KEEP items.nope", containsString("Unknown column [items.nope]"));
    }

    public void testProjectFlattenedKeyAndValue() {
        LogicalPlan plan = consuming().statement("FROM nf | KEEP id, attrs._key, attrs._value");
        assertThat(names(plan.output()), contains("id", "attrs._key", "attrs._value"));
        assertThat(projection(plan, "attrs._key").path(), equalTo("attrs"));
        assertThat(projection(plan, "attrs._key").field(), equalTo("_key"));
        assertThat(projection(plan, "attrs._value").field(), equalTo("_value"));
    }

    /** The same rule in a WHERE: the filter is on the struct field, a field of the relation like any other. */
    public void testProjectionInWhere() {
        LogicalPlan plan = consuming().statement("FROM nf | WHERE items.sku == \"a\" | KEEP id");
        assertThat(projection(plan, "items.sku").path(), equalTo("items"));
    }

    public void testProjectionInStatsBy() {
        LogicalPlan plan = consuming().statement("FROM nf | STATS c = COUNT(*) BY attrs._key");
        assertThat(names(plan.output()), contains("c", "attrs._key"));
        assertThat(projection(plan, "attrs._key").path(), equalTo("attrs"));
    }

    /** Precedence: a column the query made with that exact name wins over the struct field. */
    public void testExactColumnWins() {
        LogicalPlan plan = consuming().statement("FROM nf | EVAL items.sku = 1 | KEEP items.sku");
        assertThat(types(plan.output()), contains(DataType.INTEGER));
        assertThat(projections(plan), empty());
    }

    /** Projection does not consume: the collection is still there for NESTED_EXPAND, which then consumes the projection too. */
    public void testProjectionThenExpand() {
        LogicalPlan plan = consuming().statement("FROM nf | WHERE items.sku IS NOT NULL | NESTED_EXPAND items | KEEP id, items.sku");
        assertThat(names(plan.output()), contains("id", "items.sku"));
        assertThat(expand(plan).expanded().stream().map(Attribute::name).toList(), contains("items.qty", "items.sku"));
    }

    /** With the pragma off nothing is bound: the base's behaviour. */
    public void testProjectionNeedsThePragma() {
        mapAnalyzer().error("FROM nf | KEEP items.sku", containsString("Unknown column [items.sku]"));
    }

    // --- Renames (B3): projection and consumption find the map through the column, not its name ---

    public void testRenamedMapProjects() {
        LogicalPlan nested = consuming().statement("FROM nf | RENAME items AS o | KEEP o.sku");
        assertThat(names(nested.output()), contains("o.sku"));
        assertThat(projection(nested, "o.sku").path(), equalTo("items"));
        assertThat(projection(nested, "o.sku").field(), equalTo("sku"));
        LogicalPlan flattened = consuming().statement("FROM nf | RENAME attrs AS a | KEEP a._key");
        assertThat(names(flattened.output()), contains("a._key"));
        assertThat(projection(flattened, "a._key").path(), equalTo("attrs"));
        LogicalPlan copied = consuming().statement("FROM nf | EVAL a = attrs | KEEP a._value");
        assertThat(projection(copied, "a._value").field(), equalTo("_value"));
    }

    /** Once no column is the map under its old name, the old name reads nothing. */
    public void testOldNameStopsReadingAfterRename() {
        consuming().error("FROM nf | RENAME items AS o | KEEP items.sku", containsString("Unknown column [items.sku]"));
        consuming().error("FROM nf | RENAME attrs AS a | KEEP attrs._key", containsString("Unknown column [attrs._key]"));
    }

    /**
     * Decided: NESTED_EXPAND of a renamed map consumes what the un-renamed one does. Every name under the map's current name goes,
     * and so does every column that reads the map whatever its name: a struct field bound earlier, under the old name too.
     */
    public void testRenamedExpandConsumesReadsOfTheMap() {
        consuming().error(
            "FROM nf | WHERE items.sku IS NOT NULL | RENAME items AS o | NESTED_EXPAND o | KEEP items.sku",
            containsString("Unknown column [items.sku]")
        );
        consuming().error(
            "FROM nf | WHERE attrs._key IS NOT NULL | RENAME attrs AS a | NESTED_EXPAND a | KEEP attrs._key",
            containsString("Unknown column [attrs._key]")
        );
        LogicalPlan plan = consuming().statement("FROM nf | RENAME attrs AS a | NESTED_EXPAND a | KEEP id, a._key, a._value");
        assertThat(names(plan.output()), contains("id", "a._key", "a._value"));
    }

    /** N6: a projection is no column that replaces the struct field, so a later NESTED_ANY over the same map still binds. */
    public void testProjectionThenNestedAny() {
        for (String query : List.of(
            "FROM nf | WHERE MV_COUNT(items.sku) > 1 | WHERE NESTED_ANY(items, items.sku == \"a\")",
            "FROM nf | WHERE MV_COUNT(attrs._key) > 1 | WHERE NESTED_ANY(attrs, attrs._key == \"host\")"
        )) {
            LogicalPlan plan = consuming().minimumTransportVersion(TransportVersion.current()).statement(query);
            assertThat(query, projections(plan), not(empty()));
        }
    }

    /** N4, analyzer half: under the pragma NESTED_ANY over a flattened map reads its entries, at the map's path. */
    public void testNestedAnyOverFlattened() {
        LogicalPlan plan = consuming().minimumTransportVersion(TransportVersion.current())
            .statement("FROM nf | WHERE NESTED_ANY(attrs, attrs._key == \"host\") | KEEP id");
        List<NestedPredicate> predicates = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, predicates::add);
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().path(), equalTo("attrs"));
        assertThat(predicates.getFirst().fieldNames(), contains("attrs._key"));
        assertThat(names(plan.output()), contains("id"));
    }

    /** N7: each binding of a struct field is a column of its own, with an id of its own. */
    public void testEachBindingHasItsOwnId() {
        LogicalPlan plan = consuming().statement("FROM nf | WHERE items.sku IS NOT NULL | RENAME items AS o | KEEP o.sku, items.sku");
        assertThat(names(plan.output()), contains("o.sku", "items.sku"));
        assertThat(plan.output().get(0).id(), not(equalTo(plan.output().get(1).id())));
    }

    /**
     * N8, decided: NESTED_EXPAND x consumes the column x, every name under x, and the struct fields of the map x reads whatever their
     * name. Another copy of the map is another column and survives, as do columns that merely share a prefix of the map's path.
     */
    public void testExpandKeepsOtherCopiesOfTheMap() {
        LogicalPlan plan = consuming().statement("FROM nf | EVAL a = attrs | NESTED_EXPAND attrs | KEEP a, attrs._key");
        assertThat(names(plan.output()), contains("a", "attrs._key"));
        LogicalPlan renamed = consuming().statement("FROM nf | EVAL a = attrs | NESTED_EXPAND a | KEEP attrs, a._key");
        assertThat(names(renamed.output()), contains("attrs", "a._key"));
    }

    /**
     * N5: an open name, {@code attrs.color}, is a projection of the map column like a struct field: it is found through the column,
     * so it follows a rename, and it reads the key on today's keyed path, the field {@code attrs.color} of the row's document.
     */
    public void testOpenNameFollowsTheMapColumn() {
        LogicalPlan plain = keyed().statement("FROM nf | KEEP id, attrs.color");
        assertThat(names(plain.output()), contains("id", "attrs.color"));
        assertThat(keyRead(plain).fieldName().string(), equalTo("attrs.color"));
        LogicalPlan renamed = keyed().statement("FROM nf | RENAME attrs AS a | KEEP a.color");
        assertThat(names(renamed.output()), contains("a.color"));
        assertThat(keyRead(renamed).fieldName().string(), equalTo("attrs.color"));
        LogicalPlan copied = keyed().statement("FROM nf | EVAL a = attrs | KEEP a.color, attrs.color");
        assertThat(names(copied.output()), contains("a.color", "attrs.color"));
        keyed().error("FROM nf | RENAME attrs AS a | KEEP attrs.color", containsString("Unknown column [attrs.color]"));
    }

    /**
     * B1 (review 3): an open name is read as a key only where keys are fields on every node, as an index-resolved key column was.
     * Otherwise it is an unknown column, as on the base, not a column the shards would read as null.
     */
    public void testOpenNameNeedsFlattenedKeys() {
        consuming().minimumTransportVersion(TransportVersion.current())
            .error("FROM nf | KEEP attrs.color", containsString("Unknown column [attrs.color]"));
        assertThat(names(keyed().statement("FROM nf | KEEP attrs.color").output()), contains("attrs.color"));
    }

    /** H2 (review 3): NESTED_EXPAND consumes an open-name read of its map as it consumes a struct field, whatever its name. */
    public void testExpandConsumesOpenNameReadsOfTheMap() {
        keyed().error(
            "FROM nf | WHERE attrs.color IS NOT NULL | RENAME attrs AS a | NESTED_EXPAND a | KEEP attrs.color",
            containsString("Unknown column [attrs.color]")
        );
        keyed().error(
            "FROM nf | WHERE attrs._key IS NOT NULL | RENAME attrs AS a | NESTED_EXPAND a | KEEP attrs._key",
            containsString("Unknown column [attrs._key]")
        );
    }

    /**
     * H1 (review 3): whether a map holds names is the struct schema's own fact, not a field that happens to be called {@code _key}.
     * A nested map that declares fields {@code _key} and {@code _value} is still closed: a name it does not declare is unknown.
     */
    public void testNestedMapDeclaringKeyIsClosed() {
        TestAnalyzer analyzer = analyzer(
            true,
            index(
                "nf",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("items", "nested"),
                field("items._key", "keyword"),
                field("items._value", "keyword")
            )
        ).configuration(keyedConfiguration()).minimumTransportVersion(TransportVersion.current());
        assertThat(projection(analyzer.statement("FROM nf | KEEP items._key"), "items._key").path(), equalTo("items"));
        analyzer.error("FROM nf | KEEP items.color", containsString("Unknown column [items.color]"));
    }

    /** N5: a closed map has no open names; a name its struct does not declare stays unknown. */
    public void testClosedMapHasNoOpenNames() {
        consuming().error("FROM nf | RENAME items AS o | KEEP o.nope", containsString("Unknown column [o.nope]"));
    }

    /** The field a name read from an open map's keys loads: one, on the row's document, at the map's path plus the key. */
    private static FieldAttribute keyRead(LogicalPlan plan) {
        List<FieldAttribute> found = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, f -> {
            if (f.fieldName().string().startsWith("attrs.") && f.field().valuesAtName() && found.contains(f) == false) {
                found.add(f);
            }
        });
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    // --- Precedence (H2): a real column of that name wins; the struct field never shadows one ---

    public void testRealColumnOfAnotherIndexWins() {
        TestAnalyzer analyzer = analyzer(
            true,
            index("a", IndexMode.STANDARD, field("id", "keyword"), field("attrs", "flattened")),
            index("b", IndexMode.STANDARD, field("id", "keyword"), field("attrs", "object"), field("attrs._value", "long"))
        ).configuration(
            EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
        );
        LogicalPlan plan = analyzer.statement("FROM nf | KEEP attrs._value");
        assertThat(projections(plan), empty());
    }

    /** Generic over types: an open set with V = DOUBLE projects _value as a double, with no keyword in between. */
    public void testTypedOpenSetProjection() {
        LogicalPlan plan = typedOpenSet().statement("FROM typed | KEEP m._key, m._value");
        assertThat(types(plan.output()), contains(DataType.KEYWORD, DataType.DOUBLE));
        assertThat(projection(plan, "m._value").getDataType(), equalTo(DataType.DOUBLE));
    }

    /** The pragma builds the private struct schema for every query; a query that projects nothing must not show it. */
    public void testPragmaAloneAddsNoColumns() {
        assertThat(names(consuming().statement("FROM nf").output()), equalTo(names(mapAnalyzer().statement("FROM nf").output())));
    }

    // --- Iteration 5: map-ness is the column's map type, and rendering as a value the column's fact ---

    /**
     * A name that is {@code nested} in one index and {@code keyword} in another is a {@code keyword} column beside a conflicted
     * collection of the namespace. The column is no map, so a renamed copy of it is no collection to expand, as on the base.
     */
    public void testAKeywordColumnNamedLikeAConflictedCollectionIsNoMap() {
        TestAnalyzer analyzer = analyzer(
            false,
            index("a", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword")),
            index("b", IndexMode.STANDARD, field("id", "keyword"), field("items", "keyword"))
        );
        analyzer.error(
            "FROM nf | RENAME items AS o | NESTED_EXPAND o",
            containsString("NESTED_EXPAND requires a mapped nested field, not [o]")
        );
    }

    /** Whether a map column renders as a value is the column's fact: a flattened root does, a nested parent does not yet. */
    public void testHoldsAValueComesFromTheShape() {
        LogicalPlan plan = consuming().statement("FROM nf | NESTED_EXPAND items | KEEP attrs");
        assertThat(names(plan.output()), contains("attrs"));
        assertThat(column(plan, "attrs").field().map().rendersAsValue(), equalTo(true));
        assertThat(column(plan, "items").field().map().rendersAsValue(), equalTo(false));
        consuming().error("FROM nf | NESTED_EXPAND attrs | KEEP items", containsString("is a nested collection [items]"));
    }

    /**
     * With {@code unmapped_fields="load"} a nested column that another index does not map is wrapped as potentially unmapped; it is
     * a map all the same and expands, with the pragma off as on.
     */
    public void testAPartlyUnmappedNestedColumnExpands() {
        for (boolean mapType : List.of(false, true)) {
            TestAnalyzer analyzer = unmappedTracking(
                mapType,
                index("a", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.sku", "keyword")),
                index("b", IndexMode.STANDARD, field("id", "keyword"))
            );
            NestedExpand expand = expand(analyzer.statement("SET unmapped_fields=\"load\"; FROM nf | NESTED_EXPAND items"));
            assertThat(names(expand.expanded()), contains("items.sku"));
        }
    }

    /**
     * REVIEW-4 H-A: a keyed read bound under a renamed map is an alias of the key's field, and stays a projection of the map under
     * every later name, so expanding the map through a second rename consumes it.
     */
    public void testDoubleRenameStillConsumesAKeyedRead() {
        keyed().error(
            "FROM nf | RENAME attrs AS a | WHERE a.color == \"x\" | RENAME a AS b | NESTED_EXPAND b | KEEP a.color",
            containsString("Unknown column [a.color]")
        );
    }

    /**
     * The type nests: {@code items.parts} is a map field of {@code items}' struct. Under the pragma a name reaches through it
     * ({@code items.parts.n}: all the {@code n} across all the parts of all the items of the row) and {@code NESTED_EXPAND
     * items.parts} expands it from the row. Without the pragma the base's one-level refusal stands.
     */
    public void testAMapUnderAMap() {
        FieldCapabilitiesIndexResponse ne = index(
            "nf",
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.parts", "nested"),
            field("items.parts.n", "long")
        );
        TestAnalyzer analyzer = analyzer(true, ne).configuration(
            EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
        );
        LogicalPlan projected = analyzer.statement("FROM nf | KEEP items.parts.n");
        assertThat(types(projected.output()), contains(DataType.LONG));
        assertThat(projection(projected, "items.parts.n").inStructs(), equalTo(new EsField.InStructs("items.parts", "n", false)));
        assertThat(projection(analyzer.statement("FROM nf | KEEP items.sku"), "items.sku").path(), equalTo("items"));
        // the inner map is a field of the outer one's struct
        assertThat(column(projected, "items").field().mapType().toString(), equalTo("map<parts: map<n: long>, sku: keyword>"));
        NestedExpand inner = expand(analyzer.statement("FROM nf | NESTED_EXPAND items.parts"));
        assertThat(inner.path(), equalTo("items.parts"));
        assertThat(names(inner.expanded()), contains("items.parts.n"));
        // expanding the outer map gives its leaves; the inner map holds no value, so it is no column of the expanded rows
        assertThat(names(expand(analyzer.statement("FROM nf | NESTED_EXPAND items")).expanded()), contains("items.sku"));
        // and after the outer expansion the inner map is consumed with it
        analyzer.error("FROM nf | NESTED_EXPAND items | KEEP items.parts.n", containsString("Unknown column [items.parts.n]"));
        // without the pragma: the base
        analyzer(false, ne).error("FROM nf | NESTED_EXPAND items.parts", containsString("NESTED_EXPAND supports one nesting level"));
    }

    /** Under {@code unmapped_fields="load"}, a renamed map still projects its struct field. */
    public void testUnmappedLoadRenamedMapProjects() {
        LogicalPlan plan = consuming().statement("SET unmapped_fields=\"load\"; FROM nf | RENAME items AS o | KEEP o.sku");
        assertThat(names(plan.output()), contains("o.sku"));
        assertThat(projection(plan, "o.sku").path(), equalTo("items"));
    }

    /** NESTED_EXPAND makes exactly the columns the map type's record columns name, for both kinds. */
    public void testExpandProducesTheShapesRecordColumns() {
        for (String map : List.of("items", "attrs")) {
            LogicalPlan plan = consuming().statement("FROM nf | NESTED_EXPAND " + map);
            List<String> expected = column(plan, map).field().mapType().fields().stream().map(f -> map + "." + f.name()).toList();
            assertThat(names(expand(plan).expanded()), equalTo(expected));
        }
    }

    // --- Review 5 ---

    /**
     * B1: where the base refuses an expansion because the collection is not readable at that point, the pragma does too, with the
     * base's text: after a STATS, and for a map under a map already expanded.
     */
    public void testRefusalsKeepTheBaseText() {
        FieldCapabilitiesIndexResponse ne = index(
            "nf",
            IndexMode.STANDARD,
            field("id", "keyword"),
            field("items", "nested"),
            field("items.sku", "keyword"),
            field("items.parts", "nested"),
            field("items.parts.n", "long")
        );
        for (String query : List.of(
            "FROM nf | STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            "FROM nf | STATS c = COUNT(*) BY items | NESTED_EXPAND items",
            "FROM nf | NESTED_EXPAND items | NESTED_EXPAND items.parts"
        )) {
            String base = analyzer(false, ne).error(query, containsString("[items"));
            TestAnalyzer pragma = analyzer(true, ne).configuration(
                EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
            );
            assertThat(query, pragma.error(query, containsString("[items")), equalTo(base));
        }
    }

    /** B3: a projection binds only where every node reads the map type; otherwise the name is unknown, as on the base. */
    public void testProjectionNeedsEveryNodeToReadTheMapType() {
        TransportVersion older = TransportVersionUtils.getPreviousVersion(MapType.VERSION);
        assertThat(older.supports(NestedExpand.VERSION), equalTo(true));
        consuming().minimumTransportVersion(older).error("FROM nf | KEEP items.sku", containsString("Unknown column [items.sku]"));
        consuming().minimumTransportVersion(older)
            .error(
                "FROM nf | NESTED_EXPAND attrs",
                containsString("NESTED_EXPAND requires all nodes to support reading the structs of [attrs]")
            );
        assertThat(
            names(consuming().minimumTransportVersion(older).statement("FROM nf | NESTED_EXPAND items").output()),
            hasItem("items.sku")
        );
    }

    /**
     * S4: a struct field the indices map with different types is projected as the same field of an expansion is kept: a column of
     * the same type, not an unknown column.
     */
    public void testAConflictedStructFieldProjectsAsItExpands() {
        TestAnalyzer analyzer = analyzer(
            true,
            index("a", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.v", "long")),
            index("b", IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items.v", "keyword"))
        ).configuration(
            EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
        );
        LogicalPlan expanded = analyzer.statement("FROM nf | NESTED_EXPAND items | KEEP items.v");
        LogicalPlan projected = analyzer.statement("FROM nf | KEEP items.v");
        assertThat(names(projected.output()), contains("items.v"));
        assertThat(types(projected.output()), equalTo(types(expanded.output())));
    }

    // --- helpers ---

    private TestAnalyzer typedOpenSet() {
        EsField key = new EsField(NestedScopeField.KEY, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        EsField value = new EsField(NestedScopeField.VALUE_FIELD, DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        Map<String, EsField> mapping = new HashMap<>();
        mapping.put("id", new EsField("id", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        // the map column itself: a projection finds the map through it
        mapping.put(
            "m",
            new MapEsField(
                new EsField("m", DataType.FLATTENED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
                new MapType(
                    List.of(new MapType.Field(NestedScopeField.KEY, key), new MapType.Field(NestedScopeField.VALUE_FIELD, value)),
                    NestedScopeField.KEY
                ),
                "m",
                true,
                true,
                MapType.VERSION,
                List.of()
            )
        );
        mapping.put(
            NestedScopeField.NAMESPACE,
            NestedScopeField.withCollections(null, List.of(NestedScopeField.openCollection("m", key, value)))
        );
        EsIndex index = new EsIndex("typed", mapping, Map.of("typed", new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of());
        return EsqlTestUtils.analyzer()
            .addIndex("typed", IndexResolution.valid(index))
            .stripErrorPrefix(true)
            .minimumTransportVersion(minimumVersionAtLeast(MapType.VERSION))
            .configuration(
                EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
            );
    }

    /** The column {@code name} of the relation under {@code plan}. */
    private static FieldAttribute column(LogicalPlan plan, String name) {
        List<FieldAttribute> found = new ArrayList<>();
        plan.forEachDown(EsRelation.class, r -> r.output().forEach(a -> {
            if (a instanceof FieldAttribute f && f.name().equals(name)) {
                found.add(f);
            }
        }));
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    /** The indices {@code indices} under {@code nf}, resolved tracking the indices that do not map a field. */
    private TestAnalyzer unmappedTracking(boolean mapType, FieldCapabilitiesIndexResponse... indices) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "nf",
            false,
            AnalyzerTestUtils.fieldsInfoOnCurrentVersion(caps, mapType),
            true,
            IndexResolver.DO_NOT_GROUP
        );
        TestAnalyzer analyzer = EsqlTestUtils.analyzer()
            .addIndex("nf", resolution)
            .stripErrorPrefix(true)
            .minimumTransportVersion(minimumVersionAtLeast(MapType.VERSION));
        return mapType
            ? analyzer.configuration(
                EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
            )
            : analyzer;
    }

    /** The struct fields the plan reads, bound by a projection. */
    private static List<FieldAttribute> projections(LogicalPlan plan) {
        List<FieldAttribute> found = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, f -> {
            if (f.field() instanceof StructFieldEsField && found.contains(f) == false) {
                found.add(f);
            }
        });
        return found;
    }

    private static StructFieldEsField projection(LogicalPlan plan, String name) {
        List<FieldAttribute> found = projections(plan).stream().filter(f -> f.name().equals(name)).toList();
        assertThat(found, not(empty()));
        return (StructFieldEsField) found.getFirst().field();
    }

    /** Under the pragma {@code map_type}: the index resolved as the pragma resolves it, and the analyzer configured with it. */
    private TestAnalyzer consuming() {
        return analyzer(true).configuration(
            EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
        );
    }

    /** As {@link #consuming}, where a name under a flattened field is its key on every node. */
    private TestAnalyzer keyed() {
        return analyzer(true).configuration(keyedConfiguration()).minimumTransportVersion(TransportVersion.current());
    }

    private static Configuration keyedConfiguration() {
        return EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
            .withFlattenedKeys(true);
    }

    /** Without the pragma: the base's resolution and analysis. */
    private TestAnalyzer mapAnalyzer() {
        return analyzer(false);
    }

    private TestAnalyzer analyzer(boolean mapType) {
        return analyzer(
            mapType,
            index(
                "nf",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("attrs", "flattened"),
                field("items", "nested"),
                field("items.sku", "keyword"),
                field("items.qty", "long")
            )
        );
    }

    /** The indices {@code indices} under the one name {@code nf}. */
    private TestAnalyzer analyzer(boolean mapType, FieldCapabilitiesIndexResponse... indices) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return EsqlTestUtils.analyzer()
            .addIndex("nf", mapType ? AnalyzerTestUtils.mapTypeResolution("nf", caps) : resolution("nf", indices))
            .stripErrorPrefix(true)
            .minimumTransportVersion(minimumVersionAtLeast(MapType.VERSION));
    }

    private static NestedExpand expand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }
}
