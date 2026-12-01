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
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Node;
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
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * PROTOTYPE (map type). The limits of the one map type, under the pragma {@code map_type} unless a case says otherwise: every case
 * either works by the type's rules or fails with a clear error. {@code nf} has a flattened {@code attrs} and two nested maps,
 * {@code items {sku, qty, id}} and {@code tags {name, id}}.
 */
public class MapTypeLimitsTests extends AnalyzerTestCase {
    public MapTypeLimitsTests(VersionMode versionMode) {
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

    // --- 1. The same name nested in one index and flattened in another: no map, and nothing binds ---

    public void testNestedHereFlattenedThereIsNoMap() {
        for (boolean withKeyword : List.of(false, true)) {
            TestAnalyzer analyzer = mixed(true, withKeyword);
            analyzer.error(
                "FROM nf | NESTED_EXPAND x",
                containsString("NESTED_EXPAND cannot read [x]: [x] is [nested] in [a] but [flattened] in [b]")
            );
            analyzer.error("FROM nf | KEEP x._key", containsString("Unknown column [x._key]"));
            analyzer.error("FROM nf | KEEP x.sku", containsString("Unknown column [x.sku]"));
            assertThat(column(analyzer.statement("FROM nf | KEEP id, x"), "x").field().mapType(), nullValue());
            // the column reads as without the pragma
            assertThat(
                outputOf(analyzer.statement("FROM nf | KEEP id, x")),
                equalTo(outputOf(mixed(false, withKeyword).statement("FROM nf | KEEP id, x")))
            );
        }
    }

    // --- 2. Several maps in one query ---

    public void testSeveralMaps() {
        LogicalPlan both = ne2().statement("FROM nf | KEEP items.sku, tags.name");
        assertThat(projection(both, "items.sku").inStructs(), equalTo(new EsField.InStructs("items", "sku", false)));
        assertThat(projection(both, "tags.name").inStructs(), equalTo(new EsField.InStructs("tags", "name", false)));

        LogicalPlan oneExpanded = ne2().statement("FROM nf | NESTED_EXPAND items | KEEP tags.name, items.sku");
        assertThat(projection(oneExpanded, "tags.name").path(), equalTo("tags"));
        assertThat(names(expand(oneExpanded, "items").expanded()), hasItem("items.sku"));

        LogicalPlan twoExpanded = ne2().statement("FROM nf | NESTED_EXPAND items | NESTED_EXPAND tags | KEEP id, items.sku, tags.name");
        assertThat(names(twoExpanded.output()), contains("id", "items.sku", "tags.name"));
        assertThat(names(expand(twoExpanded, "tags").expanded()), contains("tags.id", "tags.name"));

        LogicalPlan sameField = ne2().statement("FROM nf | KEEP items.id, tags.id");
        assertThat(projection(sameField, "items.id").path(), equalTo("items"));
        assertThat(projection(sameField, "tags.id").path(), equalTo("tags"));
        assertThat(sameField.output().get(0).id(), not(equalTo(sameField.output().get(1).id())));
    }

    // --- 3. Renames and copies chained through NESTED_EXPAND ---

    public void testRenamesAndCopiesOfANestedMap() {
        assertThat(
            names(expand(ne2().statement("FROM nf | RENAME items AS a | RENAME a AS b | NESTED_EXPAND b"), "items").expanded()),
            contains("b.id", "b.qty", "b.sku")
        );
        LogicalPlan copied = ne2().statement("FROM nf | EVAL c = items | RENAME c AS d | NESTED_EXPAND d | KEEP d.sku");
        assertThat(names(copied.output()), contains("d.sku"));
        // the copy is expanded; items stays a map column of the rows, which cannot be kept by name, as on the base
        ne2().error(
            "FROM nf | EVAL c = items | RENAME c AS d | NESTED_EXPAND d | KEEP items",
            containsString("[items] is a nested collection [items]")
        );
        LogicalPlan renamedProjection = ne2().statement("FROM nf | RENAME items AS a | KEEP a.sku | RENAME a.sku AS s");
        assertThat(names(renamedProjection.output()), contains("s"));
        assertThat(projection(renamedProjection, "a.sku").path(), equalTo("items"));
        // a projection bound under an earlier name of the expanded column goes with it
        ne2().error(
            "FROM nf | RENAME items AS a | WHERE a.sku IS NOT NULL | RENAME a AS b | NESTED_EXPAND b | KEEP a.sku",
            containsString("Unknown column [a.sku]")
        );
        // one bound under another copy is read through that copy
        LogicalPlan otherCopy = ne2().statement("FROM nf | EVAL c = items | WHERE c.sku IS NOT NULL | NESTED_EXPAND items | KEEP c.sku");
        assertThat(names(otherCopy.output()), contains("c.sku"));
        assertThat(projections(otherCopy).stream().map(Attribute::name).toList(), contains("c.sku"));
        // one map expanded twice through two copies: its structs are rows after the first, so the second is refused
        ne2().error(
            "FROM nf | EVAL c = items | NESTED_EXPAND items | NESTED_EXPAND c",
            containsString("NESTED_EXPAND requires a mapped nested field, not [c]")
        );
    }

    public void testRenamesAndCopiesOfAFlattenedMap() {
        assertThat(
            names(expand(ne2().statement("FROM nf | RENAME attrs AS a | RENAME a AS b | NESTED_EXPAND b"), "attrs").expanded()),
            contains("b._key", "b._value")
        );
        LogicalPlan copied = ne2().statement("FROM nf | EVAL c = attrs | RENAME c AS d | NESTED_EXPAND d | KEEP d._key, attrs");
        assertThat(names(copied.output()), contains("d._key", "attrs"));
        assertThat(names(ne2().statement("FROM nf | RENAME attrs AS a | KEEP a.color | RENAME a.color AS s").output()), contains("s"));
        ne2().error(
            "FROM nf | RENAME attrs AS a | WHERE a.color IS NOT NULL | RENAME a AS b | NESTED_EXPAND b | KEEP a.color",
            containsString("Unknown column [a.color]")
        );
        assertThat(
            names(ne2().statement("FROM nf | EVAL c = attrs | WHERE c.color IS NOT NULL | NESTED_EXPAND attrs | KEEP c.color").output()),
            contains("c.color")
        );
        ne2().error(
            "FROM nf | EVAL c = attrs | NESTED_EXPAND attrs | NESTED_EXPAND c",
            containsString("NESTED_EXPAND requires a mapped nested field, not [c]")
        );
    }

    // --- 5. Non-keyword value types, and a non-string key ---

    public void testTypedValues() {
        for (DataType value : List.of(DataType.DOUBLE, DataType.LONG, DataType.DATETIME, DataType.IP)) {
            TestAnalyzer analyzer = typed(DataType.KEYWORD, value);
            assertThat(types(analyzer.statement("FROM typed | KEEP m._value").output()), contains(value));
            assertThat(
                types(expand(analyzer.statement("FROM typed | NESTED_EXPAND m"), "m").expanded()),
                contains(DataType.KEYWORD, value)
            );
            // the value under a name is typed as _value
            assertThat(types(analyzer.statement("FROM typed | KEEP m.color").output()), contains(value));
            assertThat(
                column(analyzer.statement("FROM typed | KEEP id"), "m").field().mapType().toString(),
                equalTo("map<_key: keyword, _value: " + value.typeName() + "> (key _key)")
            );
        }
    }

    /** A name in a query is a string, so it names a key only of a map whose keys are strings. */
    public void testANonStringKeyIsNoName() {
        TestAnalyzer analyzer = typed(DataType.LONG, DataType.KEYWORD);
        analyzer.error("FROM typed | KEEP m.color", containsString("Unknown column [m.color]"));
        assertThat(types(analyzer.statement("FROM typed | KEEP m._key").output()), contains(DataType.LONG));
        assertThat(
            types(expand(analyzer.statement("FROM typed | NESTED_EXPAND m"), "m").expanded()),
            contains(DataType.LONG, DataType.KEYWORD)
        );
        assertThat(
            column(analyzer.statement("FROM typed | KEEP id"), "m").field().mapType().toString(),
            equalTo("map<_key: long, _value: keyword> (key _key)")
        );
    }

    // --- 6. A real key named _key or _value ---

    /**
     * {@code attrs._key} is the struct field, all the keys, whatever keys the data has; the value under a key literally named
     * {@code _key} is read by expanding and filtering on the key, not by name.
     */
    public void testAKeyNamedLikeAStructField() {
        LogicalPlan plan = ne2().statement("FROM nf | KEEP attrs._key, attrs._value");
        assertThat(projection(plan, "attrs._key").inStructs(), equalTo(new EsField.InStructs("attrs", "_key", false, "_key")));
        assertThat(projection(plan, "attrs._value").inStructs(), equalTo(new EsField.InStructs("attrs", "_value", false, "_key")));
        LogicalPlan byKey = ne2().statement("FROM nf | NESTED_EXPAND attrs | WHERE attrs._key == \"_key\" | KEEP attrs._value");
        assertThat(names(byKey.output()), contains("attrs._value"));
    }

    // --- 7. Flattened inside nested ---

    public void testFlattenedInsideNested() {
        for (boolean mapType : List.of(true, false)) {
            TestAnalyzer analyzer = inner(mapType);
            NestedExpand expanded = expand(analyzer.statement("FROM nf | NESTED_EXPAND items"), "items");
            assertThat(names(expanded.expanded()), contains("items.attrs", "items.sku"));
            assertThat(types(expanded.expanded()), contains(DataType.FLATTENED, DataType.KEYWORD));
            analyzer.error(
                "FROM nf | NESTED_EXPAND items.attrs",
                containsString("NESTED_EXPAND requires a mapped nested field, not [items.attrs]")
            );
            analyzer.error("FROM nf | KEEP items.attrs._key", containsString("Unknown column [items.attrs._key]"));
            analyzer.error("FROM nf | NESTED_EXPAND items | KEEP items.attrs.color", containsString("Unknown column [items.attrs.color]"));
        }
        // the inner flattened value is a field of the struct like any other, so the map projects it
        assertThat(
            column(inner(true).statement("FROM nf | KEEP id"), "items").field().mapType().toString(),
            equalTo("map<attrs: flattened, sku: keyword>")
        );
        assertThat(
            projection(inner(true).statement("FROM nf | KEEP items.attrs"), "items.attrs").getDataType(),
            equalTo(DataType.FLATTENED)
        );
        inner(false).error("FROM nf | KEEP items.attrs", containsString("Unknown column [items.attrs]"));
    }

    // --- 8. Projection, NESTED_EXPAND and NESTED_ANY on one map ---

    public void testProjectionExpandAndNestedAny() {
        for (String map : List.of("items", "attrs")) {
            String read = map.equals("items") ? "items.sku" : "attrs._value";
            String predicate = map.equals("items") ? "items.qty > 1" : "attrs._key == \"a\"";
            LogicalPlan plan = ne2().statement(
                "FROM nf | WHERE NESTED_ANY("
                    + map
                    + ", "
                    + predicate
                    + ") | EVAL s = "
                    + read
                    + " | NESTED_EXPAND "
                    + map
                    + " | KEEP id, s, "
                    + read
            );
            assertThat(map, names(plan.output()), contains("id", "s", read));
            assertThat(map, predicates(plan), hasSize(1));
            // s is the projection bound before the expansion, a multivalue per row
            assertThat(map, projections(plan).stream().map(Attribute::name).toList(), contains(read));
            // the read of that name after the expansion is the expanded column, not the projection
            Attribute after = plan.output().get(2);
            assertThat(map, expand(plan, map).expanded(), hasItem(after));
            assertThat(map, ((FieldAttribute) after).field().inStructs(), nullValue());
        }
        LogicalPlan projectionFirst = ne2().statement("FROM nf | EVAL s = items.sku | WHERE NESTED_ANY(items, items.qty > 1) | KEEP id, s");
        assertThat(projections(projectionFirst).stream().map(Attribute::name).toList(), contains("items.sku"));
        assertThat(predicates(projectionFirst), hasSize(1));
        ne2().error("FROM nf | NESTED_EXPAND items | WHERE NESTED_ANY(items, items.qty > 1)", containsString("Unknown column [items]"));
    }

    // --- 9. The printed shape ---

    /** A plan's text shows each map column's shape beside it. */
    public void testShapeInPlans() {
        String plan = ne2().statement("FROM nf | KEEP id, items.sku, tags.name").toString(Node.NodeStringFormat.FULL);
        assertThat(plan, containsString("items{f(map<id: long, qty: long, sku: keyword>)}"));
        assertThat(plan, containsString("tags{f(map<id: long, name: keyword>)}"));
        assertThat(plan, containsString("attrs{f(map<_key: keyword, _value: keyword> (key _key) as a value)}"));
        String typed = typed(DataType.LONG, DataType.DOUBLE).statement("FROM typed | KEEP id").toString(Node.NodeStringFormat.FULL);
        assertThat(typed, containsString("m{f(map<_key: long, _value: double> (key _key) as a value)}"));
    }

    // --- helpers ---

    private TestAnalyzer ne2() {
        return analyzer(
            true,
            index(
                "nf",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("attrs", "flattened"),
                field("items", "nested"),
                field("items.sku", "keyword"),
                field("items.qty", "long"),
                field("items.id", "long"),
                field("tags", "nested"),
                field("tags.name", "keyword"),
                field("tags.id", "long")
            )
        );
    }

    private TestAnalyzer mixed(boolean mapType, boolean withKeyword) {
        List<FieldCapabilitiesIndexResponse> indices = new ArrayList<>();
        indices.add(index("a", IndexMode.STANDARD, field("id", "keyword"), field("x", "nested"), field("x.sku", "keyword")));
        indices.add(index("b", IndexMode.STANDARD, field("id", "keyword"), field("x", "flattened")));
        if (withKeyword) {
            indices.add(index("c", IndexMode.STANDARD, field("id", "keyword"), field("x", "keyword")));
        }
        return analyzer(mapType, indices.toArray(FieldCapabilitiesIndexResponse[]::new));
    }

    private TestAnalyzer inner(boolean mapType) {
        return analyzer(
            mapType,
            index(
                "nf",
                IndexMode.STANDARD,
                field("id", "keyword"),
                field("items", "nested"),
                field("items.sku", "keyword"),
                field("items.attrs", "flattened")
            )
        );
    }

    /** An index {@code typed} with an open map {@code m} of the given key and value types, as no index resolves one today. */
    private TestAnalyzer typed(DataType keyType, DataType valueType) {
        EsField key = new EsField("_key", keyType, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        EsField value = new EsField("_value", valueType, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        Map<String, EsField> mapping = new HashMap<>();
        mapping.put("id", new EsField("id", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        EsField column = new EsField("m", DataType.FLATTENED, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
        mapping.put(
            "m",
            new MapEsField(
                column,
                new MapType(List.of(new MapType.Field("_key", key), new MapType.Field("_value", value)), "_key"),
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
            .minimumTransportVersion(TransportVersion.current())
            .configuration(
                EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
                    .withFlattenedKeys(true)
            );
    }

    /** The indices under {@code nf}, resolved and analyzed with the pragma or without it; keys are fields on every node. */
    private TestAnalyzer analyzer(boolean mapType, FieldCapabilitiesIndexResponse... indices) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        TestAnalyzer analyzer = EsqlTestUtils.analyzer()
            .addIndex("nf", mapType ? AnalyzerTestUtils.mapTypeResolution("nf", caps) : AnalyzerTestUtils.mergedResolution("nf", caps))
            .stripErrorPrefix(true)
            .minimumTransportVersion(TransportVersion.current());
        return mapType
            ? analyzer.configuration(
                EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build()))
                    .withFlattenedKeys(true)
            )
            : analyzer;
    }

    private static FieldAttribute column(LogicalPlan plan, String name) {
        List<FieldAttribute> found = new ArrayList<>();
        plan.forEachDown(EsRelation.class, r -> r.output().forEach(a -> {
            if (a instanceof FieldAttribute f && f.name().equals(name)) {
                found.add(f);
            }
        }));
        assertThat(name, found, not(empty()));
        return found.getFirst();
    }

    private static NestedExpand expand(LogicalPlan plan, String path) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, e -> {
            if (e.path().equals(path)) {
                found.add(e);
            }
        });
        assertThat(path, found, hasSize(1));
        return found.getFirst();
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
        assertThat(name, found, not(empty()));
        return (StructFieldEsField) found.getFirst().field();
    }

    private static List<NestedPredicate> predicates(LogicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedPredicate.class, found::add);
        return found;
    }

    private static List<String> outputOf(LogicalPlan plan) {
        return plan.output().stream().map(a -> a.name() + ":" + a.dataType().typeName()).toList();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }
}
