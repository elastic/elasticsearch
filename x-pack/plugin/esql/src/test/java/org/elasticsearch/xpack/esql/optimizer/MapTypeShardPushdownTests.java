/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * PROTOTYPE (map type). The pushdown decisions for a struct field, planned against the statistics a real shard gives from its
 * mapping. A struct field's values are on the map's structs, never at its name on the row's document, so no query or sort on that
 * name may be pushed: {@code items.sku} names a child-document field, {@code attrs._key} a key literally called {@code _key}. Each
 * test pairs the struct field with a control on an ordinary field that the same shard does push, so a test that passes cannot
 * pass because nothing is ever pushed here.
 */
public class MapTypeShardPushdownTests extends MapperServiceTestCase {
    private static final String MAPPING = """
        { "doc": { "properties": {
          "id": { "type": "keyword" },
          "note": { "type": "text" },
          "loc": { "type": "geo_point" },
          "attrs": { "type": "flattened" },
          "items": { "type": "nested", "properties": {
            "sku": { "type": "keyword" },
            "qty": { "type": "long" },
            "note": { "type": "text" },
            "loc": { "type": "geo_point" }
          } }
        } } }""";

    private MapperService mapperService;
    private SearchStats stats;

    @Before
    public void requireCapabilityAndShard() throws IOException {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        mapperService = createMapperService(MAPPING);
        // As a data node builds it when flattened keys are fields (ComputeService): a name under a flattened field is its key
        stats = SearchContextStats.from(
            List.of(new EsqlSearchExecutionContext(createSearchExecutionContext(mapperService), QueryWarnings.EMIT, Set.of(), true))
        );
    }

    @After
    public void closeShard() throws IOException {
        IOUtils.close(mapperService);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testComparisonIsNotPushed() {
        assertThat(query("FROM nf | WHERE id == \"a\" | KEEP id"), containsString("id"));
        for (String field : List.of("items.sku", "attrs._key")) {
            PhysicalPlan plan = plan("FROM nf | WHERE " + field + " == \"a\" | KEEP id");
            assertThat(field, filters(plan), hasSize(1));
            assertThat(field, query(plan), not(containsString(field)));
        }
    }

    /** N1: a full-text function on a struct field searches its values at runtime, not the parent documents. */
    public void testMatchIsNotPushed() {
        assertThat(query("FROM nf | WHERE MATCH(id, \"a\") | KEEP id"), containsString("match"));
        for (String field : List.of("items.sku", "attrs._key", "items.note")) {
            PhysicalPlan plan = plan("FROM nf | WHERE MATCH(" + field + ", \"a\") | KEEP id");
            assertThat(field, filters(plan), hasSize(1));
            assertThat(field, query(plan), not(containsString(field)));
        }
        PhysicalPlan phrase = plan("FROM nf | WHERE MATCH_PHRASE(items.note, \"a b\") | KEEP id");
        assertThat(filters(phrase), hasSize(1));
        assertThat(query(phrase), not(containsString("items.note")));
    }

    /** N2: {@code IS NULL} on a {@code text} field is pushed as an {@code exists} query; on a struct field it must not be. */
    public void testIsNullOnTextIsNotPushed() {
        assertThat(query("FROM nf | WHERE note IS NULL | KEEP id"), containsString("exists"));
        for (String predicate : List.of("IS NULL", "IS NOT NULL")) {
            PhysicalPlan plan = plan("FROM nf | WHERE items.note " + predicate + " | KEEP id");
            assertThat(predicate, filters(plan), hasSize(1));
            assertThat(predicate, query(plan), not(containsString("items.note")));
        }
    }

    /** N3: a sort on the distance to a struct field's point is not pushed as a geo-distance sort on its name. */
    public void testGeoDistanceSortIsNotPushed() {
        String distance = "EVAL d = ST_DISTANCE(%s, TO_GEOPOINT(\"POINT(1 2)\")) | SORT d | LIMIT 5 | KEEP id, d";
        assertThat(sorts(plan("FROM nf | " + String.format(Locale.ROOT, distance, "loc"))), not(empty()));
        assertThat(sorts(plan("FROM nf | " + String.format(Locale.ROOT, distance, "items.loc"))), empty());
    }

    public void testSortIsNotPushed() {
        assertThat(sorts(plan("FROM nf | SORT id | LIMIT 5 | KEEP id")), not(empty()));
        for (String field : List.of("items.sku", "attrs._key")) {
            assertThat(field, sorts(plan("FROM nf | SORT " + field + " | LIMIT 5 | KEEP id")), empty());
        }
    }

    /**
     * N4: under the pragma {@code NESTED_ANY} reads a flattened map's entries, which are no child documents: a {@code nested} query
     * on {@code attrs} would match nothing. The shard says so, so the predicate stays in the compute engine. The control: the same
     * shard pushes it over the nested map.
     */
    public void testNestedAnyOverFlattenedIsNotPushed() {
        assertThat(query("FROM nf | WHERE NESTED_ANY(items, items.sku == \"a\") | KEEP id"), containsString("nested"));
        PhysicalPlan plan = plan("FROM nf | WHERE NESTED_ANY(attrs, attrs._key == \"host\") | KEEP id");
        List<FilterExec> filters = filters(plan);
        assertThat(filters, hasSize(1));
        assertThat(filters.getFirst().condition().anyMatch(e -> e instanceof NestedPredicate), is(true));
        assertThat(query(plan), not(containsString("nested")));
    }

    /** N5: an open name read through a renamed map is pushed as today, as a query on the key of the row's document. */
    public void testOpenNameKeepsItsPushdown() {
        for (String query : List.of(
            "FROM nf | WHERE attrs.color == \"red\" | KEEP id",
            "FROM nf | RENAME attrs AS a | WHERE a.color == \"red\" | KEEP id"
        )) {
            PhysicalPlan plan = plan(query);
            assertThat(query, filters(plan), empty());
            assertThat(query, query(plan), containsString("attrs.color"));
        }
    }

    private static List<FilterExec> filters(PhysicalPlan plan) {
        List<FilterExec> filters = new ArrayList<>();
        plan.forEachDown(FilterExec.class, filters::add);
        return filters;
    }

    private String query(String esql) {
        return query(plan(esql));
    }

    private static String query(PhysicalPlan plan) {
        List<EsQueryExec> queries = new ArrayList<>();
        plan.forEachDown(EsQueryExec.class, queries::add);
        assertThat(queries, hasSize(1));
        return String.valueOf(queries.getFirst().query());
    }

    private static List<EsQueryExec.Sort> sorts(PhysicalPlan plan) {
        List<EsQueryExec.Sort> sorts = new ArrayList<>();
        plan.forEachDown(EsQueryExec.class, q -> {
            if (q.sorts() != null) {
                sorts.addAll(q.sorts());
            }
        });
        return sorts;
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private PhysicalPlan plan(String query) {
        // keys are fields, as on the data node of these statistics
        Configuration config = EsqlTestUtils.configuration(
            new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build())
        ).withFlattenedKeys(true);
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse(
                        "nf",
                        "nf",
                        Map.of(
                            "id",
                            field("id", "keyword"),
                            "note",
                            field("note", "text"),
                            "loc",
                            field("loc", "geo_point"),
                            "attrs",
                            field("attrs", "flattened"),
                            "items",
                            field("items", "nested"),
                            "items.sku",
                            field("items.sku", "keyword"),
                            "items.qty",
                            field("items.qty", "long"),
                            "items.note",
                            field("items.note", "text"),
                            "items.loc",
                            field("items.loc", "geo_point")
                        ),
                        true,
                        IndexMode.STANDARD,
                        1,
                        0,
                        1L,
                        1L,
                        null
                    )
                )
            )
            .build();
        TestAnalyzer analyzer = EsqlTestUtils.analyzer()
            .addIndex("nf", AnalyzerTestUtils.mapTypeResolution("nf", caps))
            .minimumTransportVersion(TransportVersion.current())
            .configuration(config);
        return new TestPlannerOptimizer(config, analyzer.buildAnalyzer()).plan(query, stats);
    }
}
