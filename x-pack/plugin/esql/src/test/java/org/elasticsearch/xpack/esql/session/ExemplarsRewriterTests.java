/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;

public class ExemplarsRewriterTests extends ESTestCase {

    public void testDerivesExemplarDataStreamsFromBackingIndices() {
        IndexResolution resolution = resolution(
            Map.of(
                "",
                List.of(
                    ".ds-metrics-cpu-2026.10.01-000001",
                    ".ds-metrics-cpu-2026.10.08-000002",
                    "partial-restored-.ds-metrics-memory-2026.10.08-000001",
                    ".fs-metrics-errors-2026.10.08-000001"
                )
            )
        );

        assertEquals("exemplars-cpu,exemplars-errors,exemplars-memory", ExemplarsRewriter.exemplarIndexPattern(List.of(resolution)));
    }

    public void testDerivesCrossClusterExemplarDataStreams() {
        IndexResolution firstResolution = resolution(
            Map.of("", List.of(".ds-metrics-cpu-2026.10.08-000001"), "remote-a", List.of(".ds-metrics-cpu-2026.10.08-000001"))
        );
        IndexResolution secondResolution = resolution(
            Map.of(
                "remote-a",
                List.of(".ds-metrics-cpu-2026.10.01-000001"),
                "remote-b",
                List.of("remote-b:.ds-metrics-memory-2026.10.08-000001")
            )
        );

        assertEquals(
            "exemplars-cpu,remote-a:exemplars-cpu,remote-b:exemplars-memory",
            ExemplarsRewriter.exemplarIndexPattern(List.of(firstResolution, secondResolution))
        );
    }

    public void testIgnoresNamesThatAreNotBackingIndices() {
        IndexResolution resolution = resolution(
            Map.of(
                "",
                List.of("metrics-standalone", "custom-backing-index", ".ds-logs-app-2026.10.08-000001"),
                "remote",
                List.of("metrics-remote-standalone")
            )
        );

        assertNull(ExemplarsRewriter.exemplarIndexPattern(List.of(resolution)));
    }

    public void testIgnoresInvalidAndEmptyResolutions() {
        assertNull(
            ExemplarsRewriter.exemplarIndexPattern(
                List.of(IndexResolution.notFound("metrics-missing"), IndexResolution.empty("metrics-empty"))
            )
        );
    }

    public void testKeepsResolutionWithoutNonTimeSeriesIndices() {
        EsIndex esIndex = exemplarsIndex(Map.of(".ds-exemplars-cpu-2026.10.08-000001", IndexMode.TIME_SERIES));

        assertSame(esIndex, ExemplarsRewriter.timeSeriesIndicesOnly(esIndex));
    }

    public void testDropsNonTimeSeriesIndices() {
        EsIndex esIndex = exemplarsIndex(
            Map.of(
                ".ds-exemplars-cpu-2026.10.01-000001",
                IndexMode.STANDARD,
                ".ds-exemplars-cpu-2026.10.08-000002",
                IndexMode.TIME_SERIES,
                "remote:.ds-exemplars-memory-2026.10.08-000001",
                IndexMode.LOGSDB
            )
        );

        EsIndex filtered = ExemplarsRewriter.timeSeriesIndicesOnly(esIndex);

        assertNotNull(filtered);
        assertEquals(Set.of(".ds-exemplars-cpu-2026.10.08-000002"), filtered.indexProperties().keySet());
        // The surviving index is local, so the remote cluster is left without one and the compute service skips it.
        assertEquals(Map.of("", List.of(".ds-exemplars-cpu-2026.10.08-000002")), filtered.concreteIndices());
        // The patterns to resolve shards from are untouched; the concrete indices select from what they resolve to.
        assertEquals(esIndex.originalIndices(), filtered.originalIndices());
        assertEquals(esIndex.name(), filtered.name());
        assertEquals(esIndex.mapping(), filtered.mapping());
        assertWarnings(
            "[exemplars] skipped [.ds-exemplars-cpu-2026.10.01-000001, remote:.ds-exemplars-memory-2026.10.08-000001]: "
                + "exemplars indices must be time series indices"
        );
    }

    public void testDropsResolutionWithoutAnyTimeSeriesIndex() {
        EsIndex esIndex = exemplarsIndex(Map.of(".ds-exemplars-cpu-2026.10.08-000001", IndexMode.STANDARD));

        assertNull(ExemplarsRewriter.timeSeriesIndicesOnly(esIndex));
        assertWarnings("[exemplars] skipped [.ds-exemplars-cpu-2026.10.08-000001]: exemplars indices must be time series indices");
    }

    /**
     * An index whose mappings resolved to nothing carries no index properties at all, so there is nothing to filter and nothing to
     * warn about.
     */
    public void testKeepsResolutionWithoutIndexProperties() {
        EsIndex esIndex = exemplarsIndex(Map.of());

        assertSame(esIndex, ExemplarsRewriter.timeSeriesIndicesOnly(esIndex));
    }

    /**
     * With unlimited results ({@code _query/stream} with {@code store} {@code none}) nothing adds a limit, so a generated SORT would
     * be unbounded and rejected by the verifier although the user wrote none. The exemplars are not sorted.
     */
    public void testUnlimitedResultsWithoutLimitDoesNotSort() {
        LogicalPlan plan = exemplarsQuery(new ExemplarsSettings(true, null, false), true);

        assertThat(plan, instanceOf(Rename.class));
        assertThat(((Rename) plan).child(), instanceOf(Keep.class));
        assertThat(plan.collect(OrderBy.class), empty());
    }

    /** A configured limit bounds the sort, which then becomes a TopN, so unlimited results still sort. */
    public void testUnlimitedResultsWithLimitSortsMostRecentFirst() {
        LogicalPlan plan = exemplarsQuery(new ExemplarsSettings(true, 5, false), true);

        assertThat(plan, instanceOf(Limit.class));
        assertThat(((Limit) plan).child(), instanceOf(OrderBy.class));
    }

    /** Regular queries are capped by the default limit that the analyzer adds above the sort. */
    public void testLimitedResultsWithoutLimitSortsMostRecentFirst() {
        LogicalPlan plan = exemplarsQuery(new ExemplarsSettings(true, null, false), false);

        assertThat(plan, instanceOf(OrderBy.class));
    }

    public void testNullCheckOnMetricIsAppliedToExemplars() {
        Expression filter = exemplarsFilter("TS k8s | WHERE network.eth0.rx IS NULL | STATS max(network.eth0.rx)");

        assertTrue(filter.toString(), filter.anyMatch(NotEquals.class::isInstance));
    }

    /**
     * A cast that can't convert the metric is null for every row, whatever the metric has, so its null check says nothing about the
     * metric and can't be turned into a condition on the metric's name.
     */
    public void testNullCheckThroughCastThatDoesNotConvertTheMetricIsNotApplied() {
        Expression filter = exemplarsFilter("TS k8s | WHERE network.eth0.rx::ip IS NULL | STATS max(network.eth0.rx)");

        assertFalse(filter.toString(), filter.anyMatch(NotEquals.class::isInstance));
        assertWarnings("[network.eth0.rx] of type [integer] cannot be converted to [IP] and will be null.");
    }

    private static Expression exemplarsFilter(String query) {
        LogicalPlan metricsQuery = EsqlTestUtils.analyzer()
            .addIndex("k8s", "k8s-mappings.json", IndexMode.TIME_SERIES)
            .minimumTransportVersion(TransportVersion.current())
            .query(query);
        IndexResolution exemplars = IndexResolution.valid(
            exemplarsIndex(Map.of(".ds-exemplars-cpu-2026.10.08-000001", IndexMode.TIME_SERIES))
        );
        LogicalPlan plan = ExemplarsRewriter.exemplarsQuery(
            metricsQuery,
            List.of(),
            exemplars,
            new ExemplarsSettings(true, null, false),
            false
        );
        return plan.collect(Filter.class).getFirst().condition();
    }

    private static LogicalPlan exemplarsQuery(ExemplarsSettings settings, boolean unlimitedResults) {
        LogicalPlan metricsQuery = new LocalRelation(Source.EMPTY, List.of(), EmptyLocalSupplier.EMPTY);
        IndexResolution exemplars = IndexResolution.valid(
            exemplarsIndex(Map.of(".ds-exemplars-cpu-2026.10.08-000001", IndexMode.TIME_SERIES))
        );
        return ExemplarsRewriter.exemplarsQuery(metricsQuery, List.of(), exemplars, settings, unlimitedResults);
    }

    private static IndexResolution resolution(Map<String, List<String>> concreteIndices) {
        return IndexResolution.valid(new EsIndex("metrics-*", Map.of(), Map.of(), concreteIndices, concreteIndices));
    }

    /**
     * An exemplars resolution over the given concrete indices, named as {@code _field_caps} reports them: qualified with the cluster
     * alias in the index properties and unqualified under it in the concrete indices.
     */
    private static EsIndex exemplarsIndex(Map<String, IndexMode> indexModes) {
        Map<String, IndexProperties> indexProperties = new HashMap<>();
        Map<String, List<String>> concreteIndices = new HashMap<>();
        indexModes.forEach((index, mode) -> {
            indexProperties.put(index, new IndexProperties(mode, 1));
            var split = RemoteClusterAware.splitIndexName(index);
            concreteIndices.computeIfAbsent(split.getClusterGroupingKey(), cluster -> new ArrayList<>()).add(split.indexExpression());
        });
        EsField value = new EsField("value", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        return new EsIndex("exemplars-*", Map.of("value", value), indexProperties, Map.of("", List.of("exemplars-*")), concreteIndices);
    }
}
