/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;

import java.util.HashSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

public class EsqlFlagsTests extends ESTestCase {

    /** The setting plans the fetch phase only where it pays off, or nowhere. */
    public void testFetchPhaseMode() {
        assertThat(EsqlFlags.fetchPhaseMode(true), equalTo(FetchPhaseMode.AUTO));
        assertThat(EsqlFlags.fetchPhaseMode(false), equalTo(FetchPhaseMode.DISABLED));
    }

    public void testFetchPhaseFromClusterSettings() {
        boolean enabled = randomBoolean();
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.builder().put(EsqlFlags.ESQL_FETCH_PHASE.getKey(), enabled).build(),
            new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS)
        );
        assertThat(new EsqlFlags(clusterSettings).fetchPhaseMode(), equalTo(enabled ? FetchPhaseMode.AUTO : FetchPhaseMode.DISABLED));
    }

    /** A cluster plans the fetch phase where it pays off without any configuration. */
    public void testFetchPhaseIsAutoByDefault() {
        assertThat(EsqlFlags.ESQL_FETCH_PHASE.getDefault(Settings.EMPTY), equalTo(true));
        assertThat(EsqlFlags.DEFAULTS.fetchPhaseMode(), equalTo(FetchPhaseMode.AUTO));
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS));
        assertThat(new EsqlFlags(clusterSettings).fetchPhaseMode(), equalTo(FetchPhaseMode.AUTO));
        assertThat(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS, hasItem(EsqlFlags.ESQL_FETCH_PHASE));
    }

    /** The setting is the way to stop the fetch phase on a running cluster, so a change applies without a restart. */
    public void testFetchPhaseFollowsDynamicClusterSettings() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS));
        clusterSettings.applySettings(Settings.builder().put(EsqlFlags.ESQL_FETCH_PHASE.getKey(), false).build());
        assertThat(new EsqlFlags(clusterSettings).fetchPhaseMode(), equalTo(FetchPhaseMode.DISABLED));
        clusterSettings.applySettings(Settings.EMPTY);
        assertThat(new EsqlFlags(clusterSettings).fetchPhaseMode(), equalTo(FetchPhaseMode.AUTO));
    }

    /** Planner tests pin the mode, whatever the cluster setting says. */
    public void testWithFetchPhase() {
        for (FetchPhaseMode mode : FetchPhaseMode.values()) {
            assertThat(EsqlFlags.withFetchPhase(mode).fetchPhaseMode(), equalTo(mode));
        }
    }

    public void testParserLimitsDefaults() {
        assertThat(EsqlFlags.DEFAULTS.maxBinaryOperatorsPerExpression(), equalTo(1000));
        // the parentheses setting counts the opening and the closing ones, the parser uses half of it
        assertThat(EsqlFlags.DEFAULTS.maxParenthesesCount(), equalTo(1000));
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS));
        assertThat(new EsqlFlags(clusterSettings), equalTo(EsqlFlags.DEFAULTS));
    }

    public void testParserLimitsFollowDynamicClusterSettings() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS));
        clusterSettings.applySettings(
            Settings.builder()
                .put(EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION.getKey(), 7)
                .put(EsqlFlags.ESQL_MAX_PARENTHESES_COUNT.getKey(), 3)
                .build()
        );
        EsqlFlags flags = new EsqlFlags(clusterSettings);
        assertThat(flags.maxBinaryOperatorsPerExpression(), equalTo(7));
        assertThat(flags.maxParenthesesCount(), equalTo(3));
        assertThat(flags, equalTo(EsqlFlags.withParserLimits(7, 3)));
    }

    public void testParserLimitsMinimums() {
        assertThat(
            EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION.get(settingWithValue(EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION, 1)),
            equalTo(1)
        );
        assertThat(EsqlFlags.ESQL_MAX_PARENTHESES_COUNT.get(settingWithValue(EsqlFlags.ESQL_MAX_PARENTHESES_COUNT, 2)), equalTo(2));
        // at least one opening parenthesis must be allowed, the parser uses half of the parentheses setting
        for (var entry : new Setting<?>[] { EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION, EsqlFlags.ESQL_MAX_PARENTHESES_COUNT }) {
            int belowMinimum = entry == EsqlFlags.ESQL_MAX_PARENTHESES_COUNT ? 1 : 0;
            Settings invalid = settingWithValue(entry, belowMinimum);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> entry.get(invalid));
            assertThat(e.getMessage(), containsString(entry.getKey()));
        }
    }

    /**
     * {@code METRICS_INFO} and {@code TS_INFO} read every time series of their time range, so they are capped unless the
     * setting says otherwise.
     */
    public void testMetricsInfoMaxTimeRange() {
        TimeValue byDefault = TimeValue.timeValueDays(1);
        assertThat(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getDefault(Settings.EMPTY), equalTo(byDefault));
        assertThat(EsqlFlags.DEFAULTS.metricsInfoMaxTimeRange(), equalTo(byDefault));
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS));
        assertThat(new EsqlFlags(clusterSettings).metricsInfoMaxTimeRange(), equalTo(byDefault));

        // -1 removes the cap
        clusterSettings.applySettings(Settings.builder().put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), "-1").build());
        assertThat(new EsqlFlags(clusterSettings).metricsInfoMaxTimeRange(), equalTo(TimeValue.MINUS_ONE));

        clusterSettings.applySettings(Settings.builder().put(EsqlFlags.ESQL_METRICS_INFO_MAX_TIME_RANGE.getKey(), "7d").build());
        assertThat(new EsqlFlags(clusterSettings).metricsInfoMaxTimeRange(), equalTo(TimeValue.timeValueDays(7)));
    }

    private static Settings settingWithValue(Setting<?> setting, int value) {
        return Settings.builder().put(setting.getKey(), value).build();
    }
}
