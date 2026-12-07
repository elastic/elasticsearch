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
        assertThat(limit(Settings.EMPTY).effective(REQUESTED), equalTo(10_000L));
    }

    public void testRaisedRegularSettingShouldRaiseTheLimitUpToTheRequest() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 1_000_000).build());
        assertThat(limit.effective(REQUESTED), equalTo(1_000_000L));
        assertThat(limit.effective(10_000), equalTo(10_000L));
    }

    public void testLoweredRegularSettingShouldLowerTheLimit() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 5_000).build());
        assertThat(limit.effective(10_000), equalTo(5_000L));
    }

    public void testLoweredTimeSeriesSettingShouldLowerTheLimitForEveryQuery() {
        // ES|QL picks the setting from the query plan, which ML does not know, so the lower setting applies.
        EsqlRowLimit limit = limit(
            Settings.builder()
                .put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 1_000_000)
                .put(EsqlRowLimit.TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY, 7_000)
                .build()
        );
        assertThat(limit.effective(REQUESTED), equalTo(7_000L));
        assertThat(limit.effective(10_000), equalTo(7_000L));
    }

    public void testInvalidValueCountsAsDefault() {
        EsqlRowLimit limit = limit(Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, "abc").build());
        assertThat(limit.effective(REQUESTED), equalTo(10_000L));
    }

    public void testNodeSettingIsUsedWhenClusterSettingIsMissing() {
        Settings node = Settings.builder().put(EsqlRowLimit.RESULT_TRUNCATION_MAX_SIZE_KEY, 3_000).build();
        EsqlRowLimit limit = new EsqlRowLimit(() -> node, () -> Settings.EMPTY);
        assertThat(limit.effective(REQUESTED), equalTo(3_000L));
    }
}
