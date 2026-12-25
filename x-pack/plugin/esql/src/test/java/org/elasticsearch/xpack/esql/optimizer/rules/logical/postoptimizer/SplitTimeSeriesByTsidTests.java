/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.TimeSeriesStats;
import org.elasticsearch.common.Strings;
import org.elasticsearch.compute.lucene.query.TsidPrefixRange;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.predicate.TsidPrefixInRange;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.SubPlan;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QuerySnapshots;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.optimizer.rules.logical.postoptimizer.SplitTimeSeriesByTsid.ESTIMATED_BYTES_PER_GROUP;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class SplitTimeSeriesByTsidTests extends ESTestCase {

    public void testMemoryTargetPerSplit() {
        long memory = 1000 * ESTIMATED_BYTES_PER_GROUP;
        assertThat(SplitTimeSeriesByTsid.numSplits(0, memory, 256), equalTo(0));
        assertThat(SplitTimeSeriesByTsid.numSplits(1000, memory, 256), equalTo(1));
        assertThat(SplitTimeSeriesByTsid.numSplits(1001, memory, 256), equalTo(2));
        assertThat(SplitTimeSeriesByTsid.numSplits(10_000, memory, 4), equalTo(4));
        assertThat(SplitTimeSeriesByTsid.numSplits(Long.MAX_VALUE, memory, 256), equalTo(256));
    }

    public void testEstimatedGroupsFromIndexStats() {
        long span = 1000;
        var stats = new TimeSeriesStats(10 * span, 0, span - 1);
        assertThat(SplitTimeSeriesByTsid.estimatedGroups(List.of(stats, stats), null), equalTo(20L));
        Bucket bucket = new Bucket(
            Source.EMPTY,
            Literal.dateTime(Source.EMPTY, Instant.EPOCH),
            Literal.timeDuration(Source.EMPTY, Duration.ofMillis(100)),
            null,
            null,
            null,
            TEST_CFG
        );
        assertThat(SplitTimeSeriesByTsid.estimatedGroups(List.of(stats), bucket), equalTo(110L));
    }

    public void testForkPerPrefixRange() {
        LogicalPlan plan = rateQuery("");
        TimeSeriesAggregate aggregate = aggregate(plan);
        List<TsidPrefixRange> ranges = List.of(new TsidPrefixRange(8, 0, 128), new TsidPrefixRange(8, 128, 256));

        LogicalPlan split = SplitTimeSeriesByTsid.forkPlan(plan, aggregate, ranges);

        assertEquals(plan.output(), split.output());
        List<Fork> forks = split.collect(Fork.class);
        assertEquals(1, forks.size());
        List<LogicalPlan> branches = forks.getFirst().children();
        assertEquals(
            ranges,
            branches.stream()
                .map(branch -> asInstanceOf(TsidPrefixInRange.class, branch.collect(Filter.class).getFirst().condition()).range())
                .toList()
        );
        for (LogicalPlan branch : branches) {
            assertEquals(1, branch.collect(TimeSeriesAggregate.class).size());
        }
    }

    /** Each branch of the split reads other series, so they don't need one version, unlike the branches of a query's FORK. */
    public void testTheSplitTakesNoSnapshot() {
        assumeTrue("needs the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        // a snapshot holds the shards of concrete indices, which the relation of the test doesn't name
        LogicalPlan plan = rateQuery("").transformUp(
            EsRelation.class,
            relation -> new EsRelation(
                relation.source(),
                relation.indexPattern(),
                relation.indexMode(),
                relation.originalIndices(),
                Map.of("", List.of("k8s-1", "k8s-2")),
                relation.indexProperties(),
                relation.output()
            )
        );
        List<TsidPrefixRange> ranges = List.of(new TsidPrefixRange(8, 0, 128), new TsidPrefixRange(8, 128, 256));
        LogicalPlan split = SplitTimeSeriesByTsid.forkPlan(plan, aggregate(plan), ranges);
        assertTrue("could take one", QuerySnapshots.available(split, TransportVersion.current()));
        assertFalse(QuerySnapshots.needed(split, TransportVersion.current()));
    }

    public void testForkMapsToOneBranchPerRange() {
        TransportVersion version = TransportVersion.current();
        LogicalPlan plan = rateQuery("");
        List<TsidPrefixRange> ranges = List.of(new TsidPrefixRange(8, 0, 128), new TsidPrefixRange(8, 128, 256));
        LogicalPlan split = SplitTimeSeriesByTsid.forkPlan(plan, aggregate(plan), ranges);
        split.setOptimized();
        var physical = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(TEST_CFG, version)).optimize(
            new Mapper().map(new Versioned<>(split, version))
        );
        var requestFilter = QueryBuilders.termQuery("cluster", "prod");
        physical = PlannerUtils.integrateEsFilterIntoFragment(physical, requestFilter, version);

        assertEquals(plan.output(), physical.output());
        List<MergeExec> merges = physical.collect(MergeExec.class);
        assertEquals(1, merges.size());
        MergeExec merge = merges.getFirst();
        assertEquals(MergeExec.Kind.FORK, merge.kind());
        assertEquals(ranges.size(), merge.children().size());
        List<ExchangeExec> exchanges = merge.collect(ExchangeExec.class);
        assertEquals(ranges.size(), exchanges.size());
        assertNotEquals(exchanges.get(0).exchange(), exchanges.get(1).exchange());
        for (int i = 0; i < ranges.size(); i++) {
            FragmentExec fragment = asInstanceOf(FragmentExec.class, exchanges.get(i).child());
            assertEquals(requestFilter, fragment.esFilter());
            Filter range = fragment.fragment().collect(Filter.class).getFirst();
            assertEquals(ranges.get(i), asInstanceOf(TsidPrefixInRange.class, range.condition()).range());
        }
        List<PhysicalPlan> first = new ArrayList<>();
        merge.children().get(0).forEachDown(first::add);
        List<PhysicalPlan> second = new ArrayList<>();
        merge.children().get(1).forEachDown(second::add);
        assertEquals(first.size(), second.size());
        for (int i = 0; i < first.size(); i++) {
            assertNotEquals(first.get(i).planId(), second.get(i).planId());
        }
        SubPlan.Merge execution = asInstanceOf(SubPlan.Merge.class, PlannerUtils.buildSubPlan(physical));
        assertEquals(ranges.size(), execution.children().size());
    }

    public void testHistogramFiltersAreTheQueryFilters() {
        assertEquals(0, histogramFilters(rateQuery("")).size());
        assertEquals(1, histogramFilters(rateQuery("WHERE cluster == \"prod\"")).size());
        assertEquals(1, histogramFilters(rateQuery("WHERE cluster LIKE \"*-prod\" AND network.eth0.tx > 0")).size());
        assertTrue(histogramFilters(rateQuery("WHERE LENGTH(cluster) == 4"), TEST_CFG).isEmpty());
    }

    public void testHistogramFiltersKeepOnlyConditionsConstantPerSeries() {
        assertEquals(0, histogramFilters(rateQuery("WHERE network.eth0.tx > 0")).size());
        assertEquals(0, histogramFilters(rateQuery("WHERE @timestamp > \"2024-05-10T00:00:00Z\"")).size());
        List<QueryBuilder> dimensions = histogramFilters(rateQuery("WHERE network.eth0.tx > 0 AND pod == \"one\""));
        assertEquals(1, dimensions.size());
        assertEquals("pod", asInstanceOf(TermQueryBuilder.class, dimensions.getFirst()).fieldName());
        assertEquals(0, histogramFilters(rateQuery("WHERE network.eth0.tx > 0 OR pod == \"one\"")).size());
    }

    public void testHistogramFiltersLeaveOutFullText() {
        assertEquals(0, histogramFilters(rateQuery("WHERE KQL(\"cluster: prod\")")).size());
        List<QueryBuilder> withoutFullText = histogramFilters(rateQuery("WHERE KQL(\"cluster: prod\") AND pod == \"one\""));
        assertEquals(1, withoutFullText.size());
        assertEquals("pod", asInstanceOf(TermQueryBuilder.class, withoutFullText.getFirst()).fieldName());
        assertEquals(0, histogramFilters(rateQuery("WHERE cluster LIKE (\"prod*\", \"qa*\") OR KQL(\"pod: one\")")).size());
        List<QueryBuilder> likeList = histogramFilters(rateQuery("WHERE cluster LIKE (\"prod*\", \"qa*\") AND KQL(\"pod: one\")"));
        assertEquals(1, likeList.size());
        assertThat(Strings.toString(likeList.getFirst()), not(containsString("kql")));
    }

    public void testHistogramFiltersLeaveOutFieldsLoadedFromSource() {
        String query = "SET unmapped_fields=\"load\"; " + rateQueryText("WHERE no_such_field == \"x\" AND pod == \"one\"");
        List<QueryBuilder> filters = histogramFilters(plan(query));
        assertEquals(1, filters.size());
        assertEquals("pod", asInstanceOf(TermQueryBuilder.class, filters.getFirst()).fieldName());
        String disjunction = "SET unmapped_fields=\"load\"; " + rateQueryText("WHERE no_such_field == \"x\" OR pod == \"one\"");
        assertEquals(0, histogramFilters(plan(disjunction)).size());
    }

    public void testHistogramFiltersHaveNoSingleValueChecks() {
        for (String where : List.of("WHERE cluster == \"prod\"", "WHERE NOT (cluster == \"a\" OR pod == \"b\")")) {
            for (QueryBuilder filter : histogramFilters(rateQuery(where))) {
                assertFalse(Strings.toString(filter), Strings.toString(filter).contains(SingleValueQuery.ENTRY.name));
            }
        }
    }

    private static List<QueryBuilder> histogramFilters(LogicalPlan plan) {
        return histogramFilters(plan, TEST_CFG).orElseThrow();
    }

    private static Optional<List<QueryBuilder>> histogramFilters(LogicalPlan plan, Configuration configuration) {
        List<QueryBuilder> filters = new ArrayList<>();
        boolean translatable = SplitTimeSeriesByTsid.histogramFilters(
            aggregate(plan),
            configuration,
            LucenePushdownPredicates.forCanMatch(TransportVersion.current(), new EsqlFlags(true)),
            filters
        );
        return translatable ? Optional.of(filters) : Optional.empty();
    }

    private static TimeSeriesAggregate aggregate(LogicalPlan plan) {
        List<TimeSeriesAggregate> aggregates = plan.collect(TimeSeriesAggregate.class);
        assertEquals(1, aggregates.size());
        return aggregates.getFirst();
    }

    private static String rateQueryText(String where) {
        return "TS k8s "
            + (where.isEmpty() ? "" : "| " + where + " ")
            + "| STATS rate = SUM(RATE(network.total_bytes_in)) BY cluster, bucket = TBUCKET(1 hour)";
    }

    private static LogicalPlan rateQuery(String where) {
        return plan(rateQueryText(where));
    }

    private static LogicalPlan plan(String query) {
        TransportVersion version = TransportVersion.current();
        var index = EsIndexGenerator.esIndex(
            "k8s",
            EsqlTestUtils.loadMapping("k8s-mappings.json"),
            Map.of("k8s-1", IndexMode.TIME_SERIES, "k8s-2", IndexMode.TIME_SERIES)
        );
        var analyzer = EsqlTestUtils.analyzer().addIndex(index).minimumTransportVersion(version);
        var optimizer = new LogicalPlanOptimizer(EsqlTestUtils.unboundLogicalOptimizerContext(version));
        return optimizer.optimize(analyzer.statement(query));
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }
}
