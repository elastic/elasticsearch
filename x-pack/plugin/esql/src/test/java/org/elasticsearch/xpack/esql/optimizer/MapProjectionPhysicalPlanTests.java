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
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

/**
 * PROTOTYPE (map type). A known struct field of a map, {@code items.sku} or {@code attrs._key}, is a field of the relation: it is
 * extracted like any field, so after a {@code LIMIT} or a {@code TopN}, and a comparison on it is never pushed to Lucene as a query
 * on the parent documents, where its values are not.
 */
public class MapProjectionPhysicalPlanTests extends ESTestCase {
    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testExtractedAfterLimit() {
        for (String field : List.of("items.sku", "attrs._key")) {
            PhysicalPlan plan = plan("FROM nf | LIMIT 5 | KEEP id, " + field);
            FieldExtractExec extract = extractOf(plan, field);
            assertThat(field, limited(extract.child()), is(true));
        }
    }

    public void testExtractedAfterTopN() {
        for (String field : List.of("items.sku", "attrs._key")) {
            PhysicalPlan plan = plan("FROM nf | SORT id | LIMIT 5 | KEEP id, " + field);
            FieldExtractExec extract = extractOf(plan, field);
            assertThat(field, limited(extract.child()), is(true));
        }
    }

    /** Both struct fields of one map are extracted together, which the data node reads in one pass over the structs. */
    public void testFieldsOfOneMapExtractedTogether() {
        PhysicalPlan plan = plan("FROM nf | KEEP id, items.sku, items.qty");
        assertThat(extractOf(plan, "items.sku"), equalTo(extractOf(plan, "items.qty")));
    }

    /**
     * Iteration 5, two maps: their fields are extracted in one place, and the planner gathers each map's on its own, grouping them by
     * the map their {@code inStructs} names (EsPhysicalOperationProviders.fieldExtractPhysicalOperation): one map, one path.
     */
    public void testFieldsOfTwoMapsExtractedApart() {
        PhysicalPlan plan = plan("FROM nf | KEEP id, items.sku, items.qty, tags.name");
        FieldExtractExec extract = extractOf(plan, "items.sku");
        assertThat(extractOf(plan, "tags.name"), equalTo(extract));
        Map<String, Set<String>> byMap = new TreeMap<>();
        for (Attribute attribute : extract.attributesToExtract()) {
            if (attribute instanceof FieldAttribute field && field.field().inStructs() != null) {
                byMap.computeIfAbsent(field.field().inStructs().path(), p -> new TreeSet<>()).add(field.name());
            }
        }
        assertThat(byMap, equalTo(Map.of("items", Set.of("items.qty", "items.sku"), "tags", Set.of("tags.name"))));
    }

    /**
     * A flattened expansion keeps its structs' key through the rules that rebuild it and through physical mapping: when pruning
     * leaves only the value, the reader still needs the key's name to tell the value from the key.
     */
    public void testExpansionKeepsItsKeyThroughPruningAndMapping() {
        for (String read : List.of("attrs._value", "attrs._key")) {
            PhysicalPlan plan = plan("FROM nf | NESTED_EXPAND attrs | KEEP id, " + read);
            List<NestedExpandExec> expands = new ArrayList<>();
            plan.forEachDown(NestedExpandExec.class, expands::add);
            assertThat(read, expands, hasSize(1));
            assertThat(read, expands.getFirst().paths(), equalTo(List.of(read.substring("attrs.".length()))));
            assertThat(read, expands.getFirst().key(), equalTo("_key"));
        }
    }

    public void testWhereIsNotPushedAsAParentQuery() {
        for (String field : List.of("items.sku", "attrs._key")) {
            PhysicalPlan plan = plan("FROM nf | WHERE " + field + " == \"a\" | KEEP id");
            List<FilterExec> filters = new ArrayList<>();
            plan.forEachDown(FilterExec.class, filters::add);
            assertThat(field, filters, hasSize(1));
            List<EsQueryExec> queries = new ArrayList<>();
            plan.forEachDown(EsQueryExec.class, queries::add);
            assertThat(queries, hasSize(1));
            String query = String.valueOf(queries.getFirst().query());
            assertThat(field, query, not(containsString(field)));
        }
    }

    /** The sort stays in the compute engine: no sort reaches the source. The control: a sort on an ordinary field does. */
    public void testSortIsNotPushed() {
        assertThat(sorts(plan("FROM nf | SORT id | LIMIT 5 | KEEP id")), not(hasSize(0)));
        for (String field : List.of("items.sku", "attrs._key")) {
            assertThat(field, sorts(plan("FROM nf | SORT " + field + " | LIMIT 5 | KEEP id")), hasSize(0));
        }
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

    /** Whether a {@code LIMIT} or {@code TopN} is at or below {@code plan}, in the plan or pushed into the source. */
    private static boolean limited(PhysicalPlan plan) {
        boolean[] found = new boolean[1];
        plan.forEachDown(p -> {
            if (p instanceof LimitExec || p instanceof TopNExec || (p instanceof EsQueryExec q && q.limit() != null)) {
                found[0] = true;
            }
        });
        return found[0];
    }

    private static FieldExtractExec extractOf(PhysicalPlan plan, String name) {
        List<FieldExtractExec> found = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            for (Attribute attribute : extract.attributesToExtract()) {
                if (attribute.name().equals(name)
                    && attribute instanceof FieldAttribute field
                    && field.field() instanceof StructFieldEsField) {
                    found.add(extract);
                }
            }
        });
        assertThat(name, found, hasSize(1));
        return found.getFirst();
    }

    private static IndexFieldCapabilities field(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static PhysicalPlan plan(String query) {
        Configuration config = EsqlTestUtils.configuration(
            new QueryPragmas(Settings.builder().put(QueryPragmas.MAP_TYPE.getKey(), true).build())
        );
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse(
                        "nf",
                        "nf",
                        Map.of(
                            "id",
                            field("id", "keyword"),
                            "attrs",
                            field("attrs", "flattened"),
                            "items",
                            field("items", "nested"),
                            "items.sku",
                            field("items.sku", "keyword"),
                            "items.qty",
                            field("items.qty", "long"),
                            "tags",
                            field("tags", "nested"),
                            "tags.name",
                            field("tags.name", "keyword")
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
        return new TestPlannerOptimizer(config, analyzer.buildAnalyzer()).plan(query);
    }
}
