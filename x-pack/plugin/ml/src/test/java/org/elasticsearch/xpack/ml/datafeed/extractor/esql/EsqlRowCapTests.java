/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

public class EsqlRowCapTests extends ESTestCase {

    private static final String RESULT_MAX = "esql.query.result_truncation_max_size";
    private static final String TS_MAX = "esql.query.timeseries_result_truncation_max_size";

    public void testNoSettingsShouldGiveInjectedLimit() {
        assertThat(EsqlRowCap.DEFAULT.effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));
        assertThat(cap(Settings.EMPTY, Settings.EMPTY).effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));
    }

    public void testLowerResultMaxShouldWin() {
        int max = randomIntBetween(1, 9_999);
        assertThat(cap(Settings.EMPTY, Settings.builder().put(RESULT_MAX, max).build()).effective(), equalTo((long) max));
    }

    public void testLowerTimeSeriesMaxShouldWin() {
        int max = randomIntBetween(1, 9_999);
        assertThat(cap(Settings.EMPTY, Settings.builder().put(TS_MAX, max).build()).effective(), equalTo((long) max));
    }

    public void testSmallerOfBothSettingsShouldWin() {
        Settings settings = Settings.builder().put(RESULT_MAX, 2_000).put(TS_MAX, 500).build();
        assertThat(cap(Settings.EMPTY, settings).effective(), equalTo(500L));
    }

    public void testSettingsAboveInjectedLimitShouldNotRaiseIt() {
        Settings settings = Settings.builder().put(RESULT_MAX, 500_000).put(TS_MAX, 10_000_000).build();
        assertThat(cap(Settings.EMPTY, settings).effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));
    }

    public void testClusterSettingShouldOverrideNodeSetting() {
        Settings node = Settings.builder().put(RESULT_MAX, 100).build();
        Settings cluster = Settings.builder().put(RESULT_MAX, 3_000).build();
        assertThat(cap(node, cluster).effective(), equalTo(3_000L));
    }

    public void testNodeSettingShouldApplyWhenClusterHasNone() {
        Settings node = Settings.builder().put(RESULT_MAX, 100).build();
        assertThat(cap(node, Settings.EMPTY).effective(), equalTo(100L));
    }

    public void testNextReadShouldSeeChangedClusterSetting() {
        AtomicReference<Settings> cluster = new AtomicReference<>(Settings.EMPTY);
        EsqlRowCap cap = new EsqlRowCap(() -> Settings.EMPTY, cluster::get);
        assertThat(cap.effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));

        cluster.set(Settings.builder().put(RESULT_MAX, 2_000).build());
        assertThat(cap.effective(), equalTo(2_000L));

        cluster.set(Settings.EMPTY);
        assertThat(cap.effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));
    }

    public void testUnparsableOrNonPositiveValuesShouldFallBackToInjectedLimit() {
        for (String value : new String[] { "abc", "", "0", "-5", "1.5", "99999999999" }) {
            Settings settings = Settings.builder().put(RESULT_MAX, value).put(TS_MAX, value).build();
            assertThat(value, cap(Settings.EMPTY, settings).effective(), equalTo(EsqlDataExtractor.INJECTED_ROW_LIMIT));
        }
    }

    private static EsqlRowCap cap(Settings node, Settings cluster) {
        return new EsqlRowCap(() -> node, () -> cluster);
    }
}
