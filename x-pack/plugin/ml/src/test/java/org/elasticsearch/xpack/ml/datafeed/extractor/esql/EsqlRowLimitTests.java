/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class EsqlRowLimitTests extends ESTestCase {

    private static final long REQUESTED = 10_000_000L;

    private static EsqlRowLimit limit(Settings cluster) {
        return new EsqlRowLimit(() -> Settings.EMPTY, () -> cluster);
    }

    public void testDefaultsApplyWithoutSettings() {
        EsqlRowLimit limit = limit(Settings.EMPTY);
        assertThat(limit.effective(REQUESTED, false), equalTo(10_000L));
        assertThat(limit.effective(REQUESTED, true), equalTo(10_000_000L));
    }

    public void testRaisedSettingRaisesTheLimitUpToTheRequest() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 1_000_000).build());
        assertThat(limit.effective(REQUESTED, false), equalTo(1_000_000L));
    }

    public void testLoweredSettingLowersTheLimit() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 5_000).build());
        assertThat(limit.effective(10_000, false), equalTo(5_000L));
    }

    public void testTimeSeriesSettingAppliesOnlyToTimeSeriesSources() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY, 7_000).build());
        assertThat(limit.effective(REQUESTED, true), equalTo(7_000L));
        assertThat(limit.effective(REQUESTED, false), equalTo(10_000L));
    }

    public void testInvalidValueCountsAsDefault() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, "abc").build());
        assertThat(limit.effective(REQUESTED, false), equalTo(10_000L));
    }

    public void testNodeSettingIsUsedWhenClusterSettingIsMissing() {
        Settings node = Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 3_000).build();
        EsqlRowLimit limit = new EsqlRowLimit(() -> node, () -> Settings.EMPTY);
        assertThat(limit.effective(REQUESTED, false), equalTo(3_000L));
    }

    public void testTimeSeriesAggregationShouldNeedPromqlOrTsWithStats() {
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("PROMQL index=metrics-* rate(foo[5m])"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("TS metrics-* | STATS max(rate(x)) BY TBUCKET(1h)"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("SET a=1;\n ts m\n|\n  stats c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS metrics-*"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS metrics-* | WHERE x > 1 | KEEP @timestamp, x"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m | INLINE STATS c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("FROM logs | STATS c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("SET a=1; FROM logs | WHERE x == \"ts\""));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("FROM tsdb"));
    }

    public void testStatsInCommentsOrStringsShouldNotCountAsCommand() {
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m | WHERE x == \"| STATS\""));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m | WHERE x == \"a\\\" | STATS\""));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m | WHERE x == \"\"\"a \" | STATS\"\"\""));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m // | STATS c = count()\n| KEEP a"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m /* | STATS c = count() */ | KEEP a"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("TS m | WHERE x == \"|\" /* c */ | /* d */ STATS c = count()"));
    }

    public void testSourceShouldBeFoundAfterCommentsAndQuotedSetValues() {
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("// note\nTS metrics-* | STATS c = count()"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("/* note;\n more */ ts metrics-* | STATS c = count()"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("// a\nSET x=\"a;b\"; /* c */ // d\n PROMQL index=m up"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("SET x=\"a\\\"; b\"; TS m | STATS c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("// TS metrics-*\nFROM logs | STATS c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("/* TS */ FROM logs | STATS c = count()"));
    }

    public void testLongInputShouldNotOverflowTheStack() {
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("SET " + "x".repeat(100_000) + "; TS m | STATS c = count()"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("SET a=\"" + "x".repeat(100_000) + "\"; PROMQL index=m up"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("SET a=1; ".repeat(20_000) + "FROM logs"));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("// c\n".repeat(20_000) + "TS m | STATS c = count()"));
        assertFalse(EsqlRowLimit.isTimeSeriesAggregation("TS m | WHERE x == \"" + "x".repeat(100_000) + "\""));
        assertTrue(EsqlRowLimit.isTimeSeriesAggregation("TS m " + "| KEEP a ".repeat(20_000) + "| STATS c = count()"));
    }
}
