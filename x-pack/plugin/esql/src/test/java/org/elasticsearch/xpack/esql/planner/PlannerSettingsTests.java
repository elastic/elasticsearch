/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;

import java.util.HashSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies the dedicated time-series planner setting ({@code esql.time_series.target_chunk_rows}): its default, that
 * it is registered as a cluster setting, and that it updates independently from the regular aggregation settings.
 */
public class PlannerSettingsTests extends ESTestCase {

    public void testTimeSeriesTargetChunkRowsDefault() {
        assertThat(PlannerSettings.DEFAULTS.timeSeriesTargetChunkRows(), equalTo(100_000));
    }

    public void testTimeSeriesTargetChunkRowsIsRegistered() {
        var registeredKeys = PlannerSettings.settings().stream().map(Setting::getKey).toList();
        assertThat(registeredKeys, hasItems(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey()));
    }

    public void testTimeSeriesTargetChunkRowsIsDecoupledFromRegularAggregationSettings() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(PlannerSettings.settings()));
        // ClusterService is mocked because the Holder only reads getClusterSettings(); standing up a real
        // ClusterService would require a ThreadPool and lifecycle management without adding coverage.
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        PlannerSettings.Holder holder = new PlannerSettings.Holder(clusterService);

        assertThat(holder.get().timeSeriesTargetChunkRows(), equalTo(100_000));

        // Update a regular aggregation knob and the time-series chunk rows in a single cluster-settings change.
        clusterSettings.applySettings(
            Settings.builder()
                .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 12_345)
                .put(PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getKey(), 999)
                .build()
        );

        PlannerSettings updated = holder.get();
        assertThat(updated.partialEmitKeysThreshold(), equalTo(12_345));
        assertThat("the time-series chunk rows updates independently", updated.timeSeriesTargetChunkRows(), equalTo(999));
    }

    public void testWideRowPageSizeUpdates() {
        int initial = between(0, 10_000);
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.builder().put(PlannerSettings.WIDE_ROW_PAGE_SIZE.getKey(), initial).build(),
            new HashSet<>(PlannerSettings.settings())
        );
        // ClusterService is mocked because the Holder only reads getClusterSettings().
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        PlannerSettings.Holder holder = new PlannerSettings.Holder(clusterService);
        assertThat(holder.get().wideRowPageSize(), equalTo(initial));

        clusterSettings.applySettings(Settings.builder().put(PlannerSettings.WIDE_ROW_PAGE_SIZE.getKey(), 0).build());
        assertThat(holder.get().wideRowPageSize(), equalTo(0));

        clusterSettings.applySettings(
            Settings.builder()
                .put(PlannerSettings.WIDE_ROW_PAGE_SIZE.getKey(), 0)
                .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 12_345)
                .build()
        );
        assertThat(holder.get().partialEmitKeysThreshold(), equalTo(12_345));
        assertThat("other settings keep the value", holder.get().wideRowPageSize(), equalTo(0));
    }

    public void testAggregationBlockHashRunCombineEnabledUpdates() {
        assertThat(PlannerSettings.settings(), hasItem(PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED));
        assertThat(PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(), equalTo(true));

        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, new HashSet<>(PlannerSettings.settings()));
        // ClusterService is mocked because the Holder only reads getClusterSettings().
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        PlannerSettings.Holder holder = new PlannerSettings.Holder(clusterService);
        assertThat(holder.get().aggregationBlockHashRunCombineEnabled(), equalTo(true));

        clusterSettings.applySettings(Settings.builder().put(PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getKey(), false).build());
        assertThat(holder.get().aggregationBlockHashRunCombineEnabled(), equalTo(false));

        clusterSettings.applySettings(
            Settings.builder()
                .put(PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getKey(), false)
                .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), 12_345)
                .build()
        );
        assertThat(holder.get().partialEmitKeysThreshold(), equalTo(12_345));
        assertThat("other settings keep the value", holder.get().aggregationBlockHashRunCombineEnabled(), equalTo(false));

        clusterSettings.applySettings(Settings.builder().put(PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getKey(), true).build());
        assertThat(holder.get().aggregationBlockHashRunCombineEnabled(), equalTo(true));
    }

    public void testValuesLoadingJumboSizeRejectsNonPositive() {
        Setting<ByteSizeValue> setting = PlannerSettings.VALUES_LOADING_JUMBO_SIZE;
        Settings settings = Settings.builder().put(setting.getKey(), randomFrom("0b", "0%", "-1")).build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> setting.get(settings));
        assertThat(e.getMessage(), containsString("must be greater than zero"));
        assertThat(setting.get(Settings.builder().put(setting.getKey(), "1b").build()), equalTo(ByteSizeValue.ofBytes(1)));
    }
}
