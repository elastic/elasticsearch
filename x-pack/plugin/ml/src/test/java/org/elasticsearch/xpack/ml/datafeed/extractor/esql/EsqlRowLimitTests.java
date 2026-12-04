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

    public void testIsTimeSeriesSource() {
        assertTrue(EsqlRowLimit.isTimeSeriesSource("SET a=1;\n ts metrics-*"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("PROMQL index=metrics-* rate(foo[5m])"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("TS metrics-*"));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("FROM logs"));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("SET a=1; FROM logs | WHERE x == \"ts\""));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("FROM tsdb"));
    }

    public void testIsTimeSeriesSourceSkipsCommentsAndQuotedSetValues() {
        assertTrue(EsqlRowLimit.isTimeSeriesSource("// note\nTS metrics-*"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("/* note;\n more */ ts metrics-*"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("// a\nSET x=\"a;b\"; /* c */ // d\n PROMQL index=m up"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("SET x=\"a\\\"; b\"; TS m"));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("// TS metrics-*\nFROM logs"));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("/* TS */ FROM logs | LIMIT 1"));
    }

    public void testIsTimeSeriesSourceHandlesLongInput() {
        assertTrue(EsqlRowLimit.isTimeSeriesSource("SET " + "x".repeat(100_000) + "; TS m"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("SET a=\"" + "x".repeat(100_000) + "\"; TS m"));
        assertFalse(EsqlRowLimit.isTimeSeriesSource("SET a=1; ".repeat(20_000) + "FROM logs"));
        assertTrue(EsqlRowLimit.isTimeSeriesSource("// c\n".repeat(20_000) + "TS m"));
    }
}
