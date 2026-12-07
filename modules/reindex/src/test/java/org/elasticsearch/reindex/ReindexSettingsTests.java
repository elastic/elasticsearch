/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.apache.logging.log4j.Level;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;

import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Unit tests for {@link ReindexSettings}: initialization from {@link ClusterSettings}, dynamic updates, and validation of
 * {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING}.
 */
public class ReindexSettingsTests extends ESTestCase {

    /**
     * After construction with empty node settings, {@link ReindexSettings#pitKeepAlive()} matches the setting default
     */
    public void testPitKeepAliveMatchesDefaultWhenNodeSettingsEmpty() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);
        assertThat(reindexSettings.pitKeepAlive(), equalTo(TimeValue.timeValueMinutes(15)));
    }

    /**
     * When the PIT keep-alive setting is not registered on {@link ClusterSettings} (nodes without {@code ReindexPlugin}),
     * {@link ReindexSettings} still constructs and exposes the static default
     */
    public void testPitKeepAliveUsesDefaultWhenSettingNotRegistered() {
        ReindexSettings reindexSettings = new ReindexSettings();
        assertThat(reindexSettings.pitKeepAlive(), equalTo(TimeValue.timeValueMinutes(15)));
    }

    /**
     * When the PIT keep-alive is present in node settings at {@link ClusterSettings} construction time, the watcher initializes
     * {@link ReindexSettings#pitKeepAlive()} to that value instead of the built-in default.
     */
    public void testPitKeepAliveUsesNodeSettingAtConstruction() {
        TimeValue configured = TimeValue.timeValueMinutes(randomIntBetween(10, 30));
        Settings nodeSettings = Settings.builder()
            .put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), configured.getStringRep())
            .build();
        ClusterSettings clusterSettings = clusterSettings(nodeSettings);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);
        assertThat(reindexSettings.pitKeepAlive(), equalTo(configured));
    }

    /**
     * A dynamic cluster settings update via {@link ClusterSettings#applySettings} changes {@link ReindexSettings#pitKeepAlive()}
     * to the newly applied value.
     */
    public void testPitKeepAliveUpdatesWhenClusterSettingApplied() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);
        assertThat(reindexSettings.pitKeepAlive(), equalTo(TimeValue.timeValueMinutes(15)));

        TimeValue updated = TimeValue.timeValueMinutes(randomIntBetween(11, 45));
        clusterSettings.applySettings(
            Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), updated.getStringRep()).build()
        );

        assertThat(reindexSettings.pitKeepAlive(), equalTo(updated));
    }

    /**
     * Successive valid {@link ClusterSettings#applySettings} calls each replace the cached PIT keep-alive with the latest value.
     */
    public void testPitKeepAliveTracksLatestAppliedValue() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);

        TimeValue first = TimeValue.timeValueMinutes(12);
        clusterSettings.applySettings(
            Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), first.getStringRep()).build()
        );
        assertThat(reindexSettings.pitKeepAlive(), equalTo(first));

        TimeValue second = TimeValue.timeValueMinutes(42);
        clusterSettings.applySettings(
            Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), second.getStringRep()).build()
        );
        assertThat(reindexSettings.pitKeepAlive(), equalTo(second));
    }

    /**
     * If {@link ClusterSettings#applySettings} rejects an out-of-range value, {@link ReindexSettings#pitKeepAlive()} stays at the
     * last successfully applied value.
     */
    public void testInvalidClusterSettingUpdateDoesNotChangeCachedPitKeepAlive() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);

        TimeValue valid = TimeValue.timeValueMinutes(15);
        clusterSettings.applySettings(
            Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), valid.getStringRep()).build()
        );
        assertThat(reindexSettings.pitKeepAlive(), equalTo(valid));

        String key = ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey();
        Settings invalid = Settings.builder().put(key, "0ms").build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> clusterSettings.applySettings(invalid));
        assertThat(e.getMessage(), containsString(key));
        assertThat(reindexSettings.pitKeepAlive(), equalTo(valid));
    }

    /**
     * {@link ReindexSettings#REINDEX_PIT_KEEP_ALIVE_SETTING} parses the documented default and accepts the minimum ({@code 1ms})
     */
    public void testReindexPitKeepAliveSettingDefinition() {
        assertThat(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.EMPTY), equalTo(TimeValue.timeValueMinutes(15)));
        String key = ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey();
        assertThat(
            ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.builder().put(key, "1ms").build()),
            equalTo(TimeValue.timeValueMillis(1))
        );
    }

    /**
     * Values strictly below the minimum allowed keep-alive are rejected with a stable error message.
     */
    public void testReindexPitKeepAliveSettingRejectsBelowMinimum() {
        String key = ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.builder().put(key, "0ms").build())
        );
        assertThat(e.getMessage(), equalTo("failed to parse value [0ms] for setting [" + key + "], must be >= [1ms]"));
    }

    /**
     * The setting has no defined upper bound so accept anything
     */
    public void testReindexPitKeepAliveSettingHasNoUpperBound() {
        String key = ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey();
        long value = randomLongBetween(1, Long.MAX_VALUE);
        assertThat(
            ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.builder().put(key, value + "ms").build()),
            equalTo(TimeValue.timeValueMillis(value))
        );
    }

    /**
     * After construction with empty node settings, {@link ReindexSettings#getMemoryAccountingThresholdInBytes()} matches the
     * documented default of 1 MB.
     */
    public void testMemoryAccountingThresholdMatchesDefaultWhenNodeSettingsEmpty() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);
        assertThat(reindexSettings.getMemoryAccountingThresholdInBytes(), equalTo(ByteSizeValue.of(1, ByteSizeUnit.MB).getBytes()));
    }

    /**
     * The no-arg constructor (used by nodes that don't load ReindexPlugin and by some tests) falls back to the static default.
     */
    public void testMemoryAccountingThresholdUsesDefaultWhenSettingNotRegistered() {
        ReindexSettings reindexSettings = new ReindexSettings();
        assertThat(reindexSettings.getMemoryAccountingThresholdInBytes(), equalTo(ByteSizeValue.of(1, ByteSizeUnit.MB).getBytes()));
    }

    /**
     * A dynamic cluster settings update propagates the new threshold into the cached value.
     */
    public void testMemoryAccountingThresholdUpdatesWhenClusterSettingApplied() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings);

        ByteSizeValue updated = ByteSizeValue.of(randomIntBetween(2, 512), ByteSizeUnit.MB);
        clusterSettings.applySettings(
            Settings.builder().put(ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.getKey(), updated.getStringRep()).build()
        );

        assertThat(reindexSettings.getMemoryAccountingThresholdInBytes(), equalTo(updated.getBytes()));
    }

    /**
     * Values strictly below the 1 KB minimum are rejected so the cached value is unchanged.
     */
    public void testMemoryAccountingThresholdRejectsBelowMinimum() {
        String key = ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.getKey();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.get(Settings.builder().put(key, "512b").build())
        );
        assertThat(e.getMessage(), containsString(key));
    }

    /**
     * Assert the bulk budget is 32mb when no node setting overrides it.
     */
    public void testBulkBudgetDefaultsTo32Mb() {
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings(Settings.EMPTY), indexingPressure(ByteSizeValue.ofGb(1)));
        assertThat(reindexSettings.bulkBudgetInBytes(), equalTo(ByteSizeValue.of(32, ByteSizeUnit.MB).getBytes()));
    }

    /**
     * Assert a dynamic update of the bulk size changes the budget when it is under the ceiling.
     */
    public void testBulkBudgetUpdatesWhenClusterSettingApplied() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings, indexingPressure(ByteSizeValue.ofGb(1)));

        ByteSizeValue updated = ByteSizeValue.of(between(1, 100), ByteSizeUnit.KB);
        clusterSettings.applySettings(bulkMaxSize(updated));

        assertThat(reindexSettings.bulkBudgetInBytes(), equalTo(updated.getBytes()));
    }

    /**
     * Assert a bulk size above half of the coordinating limit is capped at that half and logged once at debug.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testBulkBudgetIsCappedAtHalfTheCoordinatingLimitAndLogged() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings, indexingPressure(ByteSizeValue.of(8, ByteSizeUnit.MB)));

        try (var mockLog = MockLog.capture(ReindexSettings.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "bulk size capped",
                    ReindexSettings.class.getCanonicalName(),
                    Level.DEBUG,
                    "[cluster.reindex.bulk_max_size] of [16777216] bytes is capped at [4194304] bytes"
                )
            );
            clusterSettings.applySettings(bulkMaxSize(ByteSizeValue.of(16, ByteSizeUnit.MB)));
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(reindexSettings.bulkBudgetInBytes(), equalTo(ByteSizeValue.of(4, ByteSizeUnit.MB).getBytes()));
    }

    /**
     * Assert a bulk size under the ceiling is applied as it is and nothing is logged.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testBulkBudgetUnderTheCeilingIsNotCappedOrLogged() {
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ReindexSettings reindexSettings = new ReindexSettings(clusterSettings, indexingPressure(ByteSizeValue.of(8, ByteSizeUnit.MB)));
        ByteSizeValue underCeiling = ByteSizeValue.of(between(1, 4096), ByteSizeUnit.KB);

        try (var mockLog = MockLog.capture(ReindexSettings.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no cap log", ReindexSettings.class.getCanonicalName(), Level.DEBUG, "*capped*")
            );
            clusterSettings.applySettings(bulkMaxSize(underCeiling));
            mockLog.assertAllExpectationsMatched();
        }

        assertThat(reindexSettings.bulkBudgetInBytes(), equalTo(underCeiling.getBytes()));
    }

    /**
     * Assert the constructors without an indexing pressure give the 32mb default with no ceiling, even when the node sets the size.
     */
    public void testConstructorsWithoutIndexingPressureGiveDefaultBudgetWithNoCeiling() {
        long defaultBytes = ByteSizeValue.of(32, ByteSizeUnit.MB).getBytes();
        assertThat(new ReindexSettings().bulkBudgetInBytes(), equalTo(defaultBytes));
        Settings nodeSettings = bulkMaxSize(ByteSizeValue.of(between(1, 100), ByteSizeUnit.KB));
        assertThat(new ReindexSettings(clusterSettings(nodeSettings)).bulkBudgetInBytes(), equalTo(defaultBytes));
    }

    private static Settings bulkMaxSize(ByteSizeValue size) {
        return Settings.builder().put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), size.getStringRep()).build();
    }

    private static IndexingPressure indexingPressure(ByteSizeValue coordinatingLimit) {
        return new IndexingPressure(Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), coordinatingLimit).build());
    }

    private static ClusterSettings clusterSettings(Settings nodeSettings) {
        return new ClusterSettings(
            nodeSettings,
            Set.of(
                ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING,
                ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING,
                ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING
            )
        );
    }
}
