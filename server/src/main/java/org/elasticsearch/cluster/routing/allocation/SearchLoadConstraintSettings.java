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
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.FeatureFlag;

/**
 * Settings definitions for the search load allocation decider and associated infrastructure
 */
public class SearchLoadConstraintSettings {

    private static final String SETTING_PREFIX = "cluster.routing.allocation.search_load.";

    private static final String CPU_THRESHOLD_KEY = SETTING_PREFIX + "cpu_threshold";
    private static final String THREAD_THRESHOLD_KEY = SETTING_PREFIX + "thread_threshold";

    /**
     * Snapshot builds default the decider to on. Release builds default it to off.
     * {@code -Des.search_load_decider_feature_flag_enabled} overrides that default.
     */
    static final FeatureFlag SEARCH_LOAD_DECIDER_FEATURE_FLAG = new FeatureFlag("search_load_decider");

    /**
     * Turns the search load decider on. While this is false, canAllocate allows every placement.
     * The default follows {@link #SEARCH_LOAD_DECIDER_FEATURE_FLAG}: on in a snapshot build, off in a release build.
     */
    public static final Setting<Boolean> SEARCH_LOAD_ENABLED_SETTING = Setting.boolSetting(
        SETTING_PREFIX + "enabled",
        SEARCH_LOAD_DECIDER_FEATURE_FLAG.isEnabled(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Thread allocation threshold (T_threads): the share of a node's thread budget that the search copies on it may use.
     * It must be above 0 and at most 1, the same bounds as the CPU threshold.
     */
    public static final Setting<Double> SEARCH_LOAD_THREAD_THRESHOLD_SETTING = new Setting<>(
        THREAD_THRESHOLD_KEY,
        "1.0",
        SearchLoadConstraintSettings::parseThreadThreshold,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private static double parseThreadThreshold(String value) {
        final double threshold = Double.parseDouble(value);
        if (Double.isNaN(threshold) || threshold <= 0.0 || threshold > 1.0) {
            throw new IllegalArgumentException(
                "Failed to parse value [" + value + "] for setting [" + THREAD_THRESHOLD_KEY + "] must be > 0 and <= 1"
            );
        }
        return threshold;
    }

    /**
     * The CPU threshold for search load (T_cpu): the share of a node's requested CPU that the search load of the shard copies on it
     * may use. The search load decider and the search tier autoscaler both read it, so they plan against the same value.
     * It must be above 0 and at most 1.
     */
    public static final Setting<Double> SEARCH_LOAD_CPU_THRESHOLD_SETTING = new Setting<>(
        CPU_THRESHOLD_KEY,
        "0.9",
        SearchLoadConstraintSettings::parseCpuThreshold,
        Setting.Property.OperatorDynamic,
        Setting.Property.NodeScope
    );

    private static double parseCpuThreshold(String value) {
        final double threshold = Double.parseDouble(value);
        if (Double.isNaN(threshold) || threshold <= 0.0 || threshold > 1.0) {
            throw new IllegalArgumentException(
                "Failed to parse value [" + value + "] for setting [" + CPU_THRESHOLD_KEY + "] must be > 0 and <= 1"
            );
        }
        return threshold;
    }

    private volatile boolean enabled;
    private volatile double cpuThreshold;
    private volatile double threadThreshold;

    public SearchLoadConstraintSettings(ClusterSettings clusterSettings) {
        clusterSettings.initializeAndWatch(SEARCH_LOAD_ENABLED_SETTING, value -> this.enabled = value);
        clusterSettings.initializeAndWatch(SEARCH_LOAD_CPU_THRESHOLD_SETTING, value -> this.cpuThreshold = value);
        clusterSettings.initializeAndWatch(SEARCH_LOAD_THREAD_THRESHOLD_SETTING, value -> this.threadThreshold = value);
    }

    /**
     * @return whether canAllocate applies the search-load thresholds
     */
    public boolean enabled() {
        return enabled;
    }

    /**
     * @return the CPU threshold (T_cpu), in (0, 1]
     */
    public double getCpuThreshold() {
        return cpuThreshold;
    }

    /**
     * @return the thread threshold (T_threads), in (0, 1]
     */
    public double getThreadThreshold() {
        return threadThreshold;
    }
}
