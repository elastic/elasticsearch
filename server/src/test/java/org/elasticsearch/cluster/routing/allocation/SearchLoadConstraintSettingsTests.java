/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing.allocation;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_CPU_THRESHOLD_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_DECIDER_FEATURE_FLAG;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_ENABLED_SETTING;
import static org.elasticsearch.cluster.routing.allocation.SearchLoadConstraintSettings.SEARCH_LOAD_THREAD_THRESHOLD_SETTING;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

public class SearchLoadConstraintSettingsTests extends ESTestCase {

    public void testSearchLoadCpuThresholdSetting() {
        assertThat(SEARCH_LOAD_CPU_THRESHOLD_SETTING.getKey(), equalTo("cluster.routing.allocation.search_load.cpu_threshold"));
        assertThat(SEARCH_LOAD_CPU_THRESHOLD_SETTING.get(Settings.EMPTY), equalTo(0.9));
        assertThat(new SearchLoadConstraintSettings(ClusterSettings.createBuiltInClusterSettings()).getCpuThreshold(), equalTo(0.9));
    }

    public void testSearchLoadCpuThresholdSettingAcceptsValidValues() {
        assertThat(cpuThreshold("0.75"), equalTo(0.75));
        assertThat(cpuThreshold("1"), equalTo(1.0));
        assertThat(cpuThreshold("0.0001"), equalTo(0.0001));
    }

    public void testSearchLoadCpuThresholdSettingRejectsInvalidValues() {
        final String aboveOne = Double.toString(randomDoubleBetween(Math.nextUp(1.0), Double.MAX_VALUE, true));
        final String negative = Double.toString(randomDoubleBetween(-Double.MAX_VALUE, -Double.MIN_VALUE, true));
        for (String invalid : new String[] {
            "0",
            "0.0",
            "-0.0",
            "-0.1",
            "1.01",
            aboveOne,
            negative,
            "NaN",
            "-NaN",
            "Infinity",
            "-Infinity",
            "75%",
            "not-a-number" }) {
            expectThrows(IllegalArgumentException.class, () -> cpuThreshold(invalid));
        }
    }

    public void testSearchLoadEnabledSetting() {
        assertThat(SEARCH_LOAD_ENABLED_SETTING.getKey(), equalTo("cluster.routing.allocation.search_load.enabled"));
        assertThat(SEARCH_LOAD_ENABLED_SETTING.get(Settings.EMPTY), equalTo(SEARCH_LOAD_DECIDER_FEATURE_FLAG.isEnabled()));
        final SearchLoadConstraintSettings settings = new SearchLoadConstraintSettings(ClusterSettings.createBuiltInClusterSettings());
        assertThat(settings.enabled(), equalTo(SEARCH_LOAD_DECIDER_FEATURE_FLAG.isEnabled()));
    }

    public void testSearchLoadThreadThresholdSetting() {
        assertThat(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.getKey(), equalTo("cluster.routing.allocation.search_load.thread_threshold"));
        assertThat(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.get(Settings.EMPTY), equalTo(1.0));
        final SearchLoadConstraintSettings settings = new SearchLoadConstraintSettings(ClusterSettings.createBuiltInClusterSettings());
        assertThat(settings.getThreadThreshold(), equalTo(1.0));
    }

    /**
     * A thread threshold above zero and at most one is accepted
     */
    public void testSearchLoadThreadThresholdSettingAcceptsValidValues() {
        assertThat(threadThreshold("0.0001"), equalTo(0.0001));
        assertThat(threadThreshold("1"), equalTo(1.0));
        assertThat(threadThreshold("1.0"), equalTo(1.0));
        final double valueBetweenZeroAndOne = randomDoubleBetween(Math.nextUp(0.0d), 1.0d, true);
        assertThat(threadThreshold(Double.toString(valueBetweenZeroAndOne)), equalTo(valueBetweenZeroAndOne));
    }

    /**
     * A thread threshold of zero, below zero, above one, or not a finite number is rejected.
     */
    public void testSearchLoadThreadThresholdSettingRejectsInvalidValues() {
        final String negative = Double.toString(randomDoubleBetween(-Double.MAX_VALUE, -Double.MIN_VALUE, true));
        final String aboveOne = Double.toString(randomDoubleBetween(Math.nextUp(1.0d), Double.MAX_VALUE, false));
        for (String invalid : new String[] {
            "0",
            "0.0",
            "-0.1",
            negative,
            "1.05",
            aboveOne,
            "NaN",
            "Infinity",
            "-Infinity",
            "not-a-number" }) {
            expectThrows(IllegalArgumentException.class, () -> threadThreshold(invalid));
        }
    }

    public void testSettings() {
        assertThat(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, hasItem(SEARCH_LOAD_CPU_THRESHOLD_SETTING));
        assertThat(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, hasItem(SEARCH_LOAD_ENABLED_SETTING));
        assertThat(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, hasItem(SEARCH_LOAD_THREAD_THRESHOLD_SETTING));
        assertTrue(SEARCH_LOAD_CPU_THRESHOLD_SETTING.isDynamic());
        assertTrue(SEARCH_LOAD_CPU_THRESHOLD_SETTING.isOperatorOnly());
        assertTrue(SEARCH_LOAD_ENABLED_SETTING.isDynamic());
        assertTrue(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.isDynamic());
        assertFalse(SEARCH_LOAD_ENABLED_SETTING.isOperatorOnly());
        assertFalse(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.isOperatorOnly());
    }

    public void testCpuThresholdFollowsClusterSettingUpdates() {
        final double initialThreshold = randomDoubleBetween(0.0, 1.0, false);
        final boolean setAtConstruction = randomBoolean();
        final ClusterSettings clusterSettings = setAtConstruction
            ? ClusterSettings.createBuiltInClusterSettings(cpuThresholdSettings(initialThreshold))
            : ClusterSettings.createBuiltInClusterSettings();
        final SearchLoadConstraintSettings settings = new SearchLoadConstraintSettings(clusterSettings);
        if (setAtConstruction == false) {
            assertThat(settings.getCpuThreshold(), equalTo(0.9));
            clusterSettings.applySettings(cpuThresholdSettings(initialThreshold));
        }
        assertThat(settings.getCpuThreshold(), equalTo(initialThreshold));

        final double updatedThreshold = randomDoubleBetween(0.0, 1.0, false);
        clusterSettings.applySettings(cpuThresholdSettings(updatedThreshold));
        assertThat(settings.getCpuThreshold(), equalTo(updatedThreshold));

        final double invalidThreshold = randomFrom(0.0, -0.1, 1.01, Double.NaN);
        expectThrows(IllegalArgumentException.class, () -> clusterSettings.applySettings(cpuThresholdSettings(invalidThreshold)));
        assertThat(settings.getCpuThreshold(), equalTo(updatedThreshold));
    }

    private static double threadThreshold(String value) {
        return SEARCH_LOAD_THREAD_THRESHOLD_SETTING.get(
            Settings.builder().put(SEARCH_LOAD_THREAD_THRESHOLD_SETTING.getKey(), value).build()
        );
    }

    private static double cpuThreshold(String value) {
        return SEARCH_LOAD_CPU_THRESHOLD_SETTING.get(Settings.builder().put(SEARCH_LOAD_CPU_THRESHOLD_SETTING.getKey(), value).build());
    }

    private static Settings cpuThresholdSettings(double value) {
        return Settings.builder().put(SEARCH_LOAD_CPU_THRESHOLD_SETTING.getKey(), value).build();
    }
}
