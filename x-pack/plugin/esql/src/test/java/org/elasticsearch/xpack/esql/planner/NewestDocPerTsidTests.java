/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Tests which data-node time-series aggregations {@link NewestDocPerTsid#suffices} for. In the {@code k8s} index,
 * {@code network.eth0.tx} is a gauge, so {@code IgnoreNullMetrics} requires it to exist, while {@code network.bytes_in} is a plain
 * long that it leaves alone.
 */
public class NewestDocPerTsidTests extends ESTestCase {

    public void testLastOverTime() {
        assertSuffices("TS k8s | STATS max(last_over_time(network.eth0.tx))");
        assertSuffices("TS k8s | STATS max(last_over_time(network.eth0.tx)) BY cluster");
        assertSuffices("TS k8s | STATS sum(last_over_time(network.eth0.tx)), avg(last_over_time(network.eth0.tx)) BY cluster, pod");
    }

    public void testLastOverTimeOfTwoFields() {
        // IgnoreNullMetrics only requires one of them to exist, so the newest document may lack the other
        assertDoesNotSuffice("TS k8s | STATS max(last_over_time(network.eth0.tx)), max(last_over_time(network.eth0.rx))");
        assertSuffices(
            "TS k8s | WHERE network.eth0.tx IS NOT NULL AND network.eth0.rx IS NOT NULL "
                + "| STATS max(last_over_time(network.eth0.tx)), max(last_over_time(network.eth0.rx))"
        );
    }

    public void testPushedDownFilters() {
        assertSuffices("TS k8s | WHERE cluster == \"prod\" | STATS max(last_over_time(network.eth0.tx)) BY pod");
        assertSuffices("TS k8s | WHERE @timestamp > \"2024-05-10T00:00:00Z\" | STATS max(last_over_time(network.eth0.tx)) BY pod");
    }

    public void testFilterAfterSource() {
        assertDoesNotSuffice("TS k8s | WHERE LENGTH(pod) > 3 | STATS max(last_over_time(network.eth0.tx)) BY cluster");
    }

    public void testFieldWithoutExistsQuery() {
        assertDoesNotSuffice("TS k8s | STATS max(last_over_time(network.bytes_in))");
    }

    public void testFieldWithExistsQuery() {
        assertSuffices("TS k8s | WHERE network.bytes_in IS NOT NULL | STATS max(last_over_time(network.bytes_in))");
    }

    public void testOtherAggregations() {
        assertDoesNotSuffice("TS k8s | STATS max(first_over_time(network.eth0.tx))");
        assertDoesNotSuffice("TS k8s | STATS max(max_over_time(network.eth0.tx))");
        assertDoesNotSuffice("TS k8s | STATS max(last_over_time(network.eth0.tx)), max(max_over_time(network.eth0.rx))");
        assertDoesNotSuffice("TS k8s | STATS max(rate(network.total_bytes_in))");
    }

    public void testTimeBucket() {
        assertSufficesPerTimeBucket("TS k8s | STATS max(last_over_time(network.eth0.tx)) BY TBUCKET(1 hour)", Duration.ofHours(1));
        assertSufficesPerTimeBucket("TS k8s | STATS max(last_over_time(network.eth0.tx)) BY cluster, TBUCKET(1 hour)", Duration.ofHours(1));
        assertSufficesPerTimeBucket(
            "TS k8s | STATS max(last_over_time(network.eth0.tx)) BY BUCKET(@timestamp, 5 minutes)",
            Duration.ofMinutes(5)
        );
        assertSufficesPerTimeBucket(
            "TS k8s | WHERE cluster == \"prod\" | STATS max(last_over_time(network.eth0.tx)) BY pod, TBUCKET(1 minute)",
            Duration.ofMinutes(1)
        );
        assertDoesNotSuffice("TS k8s | STATS max(max_over_time(network.eth0.tx)) BY TBUCKET(1 hour)");
        assertDoesNotSuffice("TS k8s | STATS max(last_over_time(network.bytes_in)) BY TBUCKET(1 hour)");
    }

    public void testNoTimeBucket() {
        assertNull(
            NewestDocPerTsid.mode(dataNodeAggregate("TS k8s | STATS max(last_over_time(network.eth0.tx))"), FoldContext.small())
                .timeBucket()
        );
    }

    /**
     * Aggregations that can't use the newest document of each series keep reading from the standard source.
     */
    public void testStandardSource() {
        assertSourceIndexMode("TS k8s | STATS max(max_over_time(network.eth0.tx))", IndexMode.STANDARD);
        assertSourceIndexMode("TS k8s | STATS max(max_over_time(network.eth0.tx)) BY TBUCKET(1 hour)", IndexMode.STANDARD);
        // TSTEP rounds up, so the source can't tell the buckets of a series apart
        assertSourceIndexMode(
            "TS k8s | STATS max(last_over_time(network.eth0.tx)) BY TSTEP(1 hour, \"2024-05-10T00:00:00Z\", \"2024-05-11T00:00:00Z\")",
            IndexMode.STANDARD
        );
        assertSourceIndexMode(
            "TS k8s | STATS max(last_over_time(network.eth0.tx)), max(max_over_time(network.eth0.rx))",
            IndexMode.STANDARD
        );
    }

    private static void assertSuffices(String query) {
        TimeSeriesAggregateExec aggregate = dataNodeAggregate(query);
        assertTrue(query + "\n" + aggregate, NewestDocPerTsid.suffices(aggregate));
        // Only the time-series source can skip to the newest document of each series
        assertSourceIndexMode(query, IndexMode.TIME_SERIES);
    }

    /**
     * Asserts that the newest document of each bucket of each series suffices, and that the source rounds timestamps down to the
     * start of buckets of {@code bucket}.
     */
    private static void assertSufficesPerTimeBucket(String query, Duration bucket) {
        assertSuffices(query);
        Rounding.Prepared timeBucket = NewestDocPerTsid.mode(dataNodeAggregate(query), FoldContext.small()).timeBucket();
        assertNotNull(query, timeBucket);
        long timestamp = Instant.parse("2024-05-10T12:34:56.789Z").toEpochMilli();
        long bucketStart = timestamp - Math.floorMod(timestamp, bucket.toMillis());
        assertThat(query, timeBucket.round(timestamp), equalTo(bucketStart));
    }

    private static void assertSourceIndexMode(String query, IndexMode indexMode) {
        List<EsQueryExec> sources = dataNodeAggregate(query).collect(EsQueryExec.class);
        assertThat(query, sources, hasSize(1));
        assertThat(query, sources.getFirst().indexMode(), equalTo(indexMode));
    }

    private static void assertDoesNotSuffice(String query) {
        assertFalse(query, NewestDocPerTsid.suffices(dataNodeAggregate(query)));
    }

    /**
     * The time-series aggregation that reads from the source on the data nodes.
     */
    private static TimeSeriesAggregateExec dataNodeAggregate(String query) {
        var analyzer = EsqlTestUtils.analyzer()
            .minimumTransportVersion(TransportVersion.current())
            .addIndex("k8s", "k8s-mappings.json", IndexMode.TIME_SERIES)
            .buildAnalyzer();
        PhysicalPlan plan = new TestPlannerOptimizer(EsqlTestUtils.TEST_CFG, analyzer).plan(query);
        List<TimeSeriesAggregateExec> aggregates = plan.collect(TimeSeriesAggregateExec.class)
            .stream()
            .filter(agg -> agg.anyMatch(p -> p instanceof EsQueryExec) && agg.anyMatch(p -> p instanceof ExchangeExec) == false)
            .toList();
        assertThat(plan.toString(), aggregates, hasSize(1));
        return aggregates.getFirst();
    }
}
