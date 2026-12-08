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
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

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

    public void testBulkMaxSizeSettingDefaultsToMinusOne() {
        assertThat(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.EMPTY), equalTo(ByteSizeValue.MINUS_ONE));
    }

    public void testSettingIsOperatorDynamicAndProjectScoped() {
        Setting<ByteSizeValue> setting = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING;
        assertTrue(
            setting.getProperties()
                .containsAll(Set.of(Setting.Property.OperatorDynamic, Setting.Property.NodeScope, Setting.Property.ProjectScope))
        );
        assertTrue(setting.isDynamic());
        assertTrue(setting.isOperatorOnly());
    }

    /**
     * Assert the setting accepts 1b and any larger size.
     */
    public void testBulkMaxSizeSettingAcceptsOneByteAndAbove() {
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        assertThat(
            ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "1b").build()),
            equalTo(ByteSizeValue.ofBytes(1))
        );
        ByteSizeValue size = ByteSizeValue.ofBytes(between(1, Integer.MAX_VALUE));
        assertThat(
            ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, size.getStringRep()).build()),
            equalTo(size)
        );
    }

    /**
     * Assert zero is rejected with a message that says to use -1 to turn splitting off or at least 1b, whatever unit it is written in.
     */
    public void testBulkMaxSizeSettingRejectsZero() {
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "0").build())
        );
        assertThat(e.getMessage(), equalTo("[" + key + "] must be -1 to turn off splitting, or at least 1b, but was [0]"));
        String otherUnit = randomFrom("0b", "0kb", "0mb");
        e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, otherUnit).build())
        );
        assertThat(e.getMessage(), containsString("[" + key + "] must be -1 to turn off splitting, or at least 1b, but was ["));
    }

    /**
     * Assert a fraction of a byte is rejected as a malformed size, and that a settings update to zero is rejected.
     */
    public void testBulkMaxSizeSettingRejectsSizeBelowOneByteAndZeroOnUpdate() {
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "0.5b").build())
        );
        assertThat(e.getMessage(), containsString(key));
        ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        e = expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(bulkMaxSize(ByteSizeValue.ofBytes(0)), true));
        assertThat(e.getMessage(), containsString("[" + key + "] must be -1 to turn off splitting, or at least 1b"));
    }

    /**
     * Assert the setting accepts -1 and rejects anything below it.
     */
    public void testBulkMaxSizeSettingMinimumIsMinusOne() {
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        assertThat(
            ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "-1").build()),
            equalTo(ByteSizeValue.MINUS_ONE)
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "-" + between(2, 1000)).build())
        );
        assertThat(e.getMessage(), containsString(key));
    }

    /**
     * Assert the default leaves splitting off, so the budget is unbounded whatever the coordinating limit is.
     */
    public void testDefaultDisablesSplitting() {
        ReindexSettings reindexSettings = reindexSettings(
            Settings.EMPTY,
            randomCoordinatingLimit(),
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        assertThat(budgetInBytes(reindexSettings), equalTo(Long.MAX_VALUE));
    }

    /**
     * Assert a cluster value of -1 gives an unbounded budget and the ceiling doesn't apply to it.
     */
    public void testMinusOneDisablesSplitting() {
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.MINUS_ONE),
            ByteSizeValue.ofKb(between(1, 8)),
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        assertThat(budgetInBytes(reindexSettings), equalTo(Long.MAX_VALUE));
    }

    /**
     * Assert a cluster value under the ceiling is used as it is.
     */
    public void testClusterValueUnderTheCeilingIsUsed() {
        ByteSizeValue limit = randomCoordinatingLimit();
        long configured = between(1, (int) (limit.getBytes() / 2));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(configured)),
            limit,
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        assertThat(budgetInBytes(reindexSettings), equalTo(configured));
    }

    /**
     * Assert a dynamic update of the cluster value reaches a budget that was bound before the update, including to and from -1.
     */
    public void testClusterValueChangeAppliesToNextBulk() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ReindexSettings reindexSettings = reindexSettings(
            Settings.EMPTY,
            limit,
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        ReindexSettings.BulkBudget budget = reindexSettings.bulkBudgetForCurrentProject();
        assertThat(budget.inBytes(null), equalTo(Long.MAX_VALUE));

        long updated = between(1, (int) (limit.getBytes() / 2));
        clusterService.getClusterSettings().applySettings(bulkMaxSize(ByteSizeValue.ofBytes(updated)));
        assertThat(budget.inBytes(null), equalTo(updated));

        clusterService.getClusterSettings().applySettings(bulkMaxSize(ByteSizeValue.MINUS_ONE));
        assertThat(budget.inBytes(null), equalTo(Long.MAX_VALUE));
    }

    /**
     * Assert a cluster value above half of the coordinating limit is capped at that half and logged at debug.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testClusterValueAboveTheCeilingIsCappedAndLogged() {
        long ceiling = ByteSizeValue.of(4, ByteSizeUnit.MB).getBytes();
        long configured = ceiling + between(1, 1000);
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(configured)),
            ByteSizeValue.of(8, ByteSizeUnit.MB),
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );

        assertCappedAndLogged(reindexSettings, configured, ceiling);
    }

    /**
     * Assert a cluster value under the ceiling is used as it is and nothing is logged.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testClusterValueUnderTheCeilingIsNotLogged() {
        ByteSizeValue underCeiling = ByteSizeValue.of(between(1, 4096), ByteSizeUnit.KB);
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(underCeiling),
            ByteSizeValue.of(8, ByteSizeUnit.MB),
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );

        try (var mockLog = MockLog.capture(ReindexSettings.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no cap log", ReindexSettings.class.getCanonicalName(), Level.DEBUG, "*capped*")
            );
            assertThat(budgetInBytes(reindexSettings), equalTo(underCeiling.getBytes()));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * Assert a project's own value is used instead of a different cluster value.
     */
    public void testProjectValueWinsOverClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        long projectValue = clusterValue + between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(projectValue)));

        assertThat(budgetInBytes(reindexSettings), equalTo(projectValue));
    }

    /**
     * Assert a project value of -1 turns splitting off for that project even when the cluster value is positive.
     */
    public void testProjectMinusOneBeatsClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(between(1, (int) (limit.getBytes() / 2)))),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.MINUS_ONE));

        assertThat(budgetInBytes(reindexSettings), equalTo(Long.MAX_VALUE));
    }

    /**
     * Assert a project value above half of the coordinating limit is capped at that half and logged at debug.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testProjectValueAboveTheCeilingIsClamped() {
        ProjectId projectId = randomUniqueProjectId();
        long ceiling = ByteSizeValue.of(4, ByteSizeUnit.MB).getBytes();
        long configured = ceiling + between(1, 1000);
        ReindexSettings reindexSettings = reindexSettings(
            Settings.EMPTY,
            ByteSizeValue.of(8, ByteSizeUnit.MB),
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(configured)));

        assertCappedAndLogged(reindexSettings, configured, ceiling);
    }

    /**
     * Assert a project that has settings but none for the bulk size uses the cluster value.
     */
    public void testProjectWithoutValueUsesClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 2));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), "1m").build());

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert a project that isn't in the registry uses the cluster value, even when another project has its own.
     */
    public void testUnknownProjectUsesClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        setProjectSettings(randomUniqueProjectId(), bulkMaxSize(ByteSizeValue.ofBytes(clusterValue + between(1, 1000))));

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert a resolver that doesn't support multiple projects never reads the registry, so the cluster value is used.
     */
    public void testSingleProjectIgnoresRegistry() {
        ByteSizeValue limit = randomCoordinatingLimit();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY
        );
        setProjectSettings(Metadata.DEFAULT_PROJECT_ID, bulkMaxSize(ByteSizeValue.ofBytes(clusterValue + between(1, 1000))));

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert a change to a project's value, and removing it, reaches a budget that was bound before the change.
     */
    public void testProjectValueChangeAppliesToNextBulk() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        long first = clusterValue + between(1, (int) (limit.getBytes() / 8));
        long second = first + between(1, (int) (limit.getBytes() / 8));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        ReindexSettings.BulkBudget budget = reindexSettings.bulkBudgetForCurrentProject();
        assertThat(budget.inBytes(null), equalTo(clusterValue));

        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(first)));
        assertThat(budget.inBytes(null), equalTo(first));

        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(second)));
        assertThat(budget.inBytes(null), equalTo(second));

        setProjectSettings(projectId, Settings.EMPTY);
        assertThat(budget.inBytes(null), equalTo(clusterValue));
    }

    /**
     * Assert a budget keeps the project it was created for, because the thread that later reads it may carry a different project.
     */
    public void testBudgetStaysBoundToTheProjectItWasCreatedFor() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId bound = randomUniqueProjectId();
        ProjectId other = randomUniqueProjectId();
        long boundValue = between(1, (int) (limit.getBytes() / 4));
        long otherValue = boundValue + between(1, (int) (limit.getBytes() / 4));
        AtomicReference<ProjectId> current = new AtomicReference<>(bound);
        ReindexSettings reindexSettings = reindexSettings(Settings.EMPTY, limit, TestProjectResolvers.singleProject(current::get));
        setProjectSettings(bound, bulkMaxSize(ByteSizeValue.ofBytes(boundValue)));
        setProjectSettings(other, bulkMaxSize(ByteSizeValue.ofBytes(otherValue)));

        ReindexSettings.BulkBudget budget = reindexSettings.bulkBudgetForCurrentProject();
        current.set(other);

        assertThat(budget.inBytes(null), equalTo(boundValue));
        assertThat(reindexSettings.bulkBudgetForCurrentProject().inBytes(null), equalTo(otherValue));
    }

    /**
     * Assert the cluster value is used when the project of the calling thread can't be resolved.
     */
    public void testUnresolvableProjectUsesClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        long clusterValue = between(1, (int) (limit.getBytes() / 2));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.mustExecuteFirst()
        );

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert the cluster value is used when the project's value can't be read, which includes a value below the -1 minimum.
     */
    public void testUnreadableProjectValueUsesClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 2));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(
            projectId,
            Settings.builder()
                .put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), randomFrom("garbage", "-2", "-" + between(2, 1000)))
                .build()
        );

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert the constructors without a cluster service give a fixed 16mb with no ceiling, even when the node sets another size.
     */
    public void testNoArgSettingsUseFixedDefaultWithoutCeiling() {
        long fixed = ByteSizeValue.of(16, ByteSizeUnit.MB).getBytes();
        assertThat(budgetInBytes(new ReindexSettings()), equalTo(fixed));
        Settings nodeSettings = bulkMaxSize(randomBoolean() ? ByteSizeValue.MINUS_ONE : ByteSizeValue.of(between(1, 100), ByteSizeUnit.KB));
        assertThat(budgetInBytes(new ReindexSettings(clusterSettings(nodeSettings))), equalTo(fixed));
    }

    /**
     * Assert a request value is used instead of both a different project value and a different cluster value.
     */
    public void testRequestValueWinsOverProjectAndClusterValues() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long quarter = limit.getBytes() / 4;
        long requested = between(1, (int) quarter);
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(requested + between(1, (int) quarter))),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(requested + between(1, (int) quarter))));

        assertThat(requestBudgetInBytes(reindexSettings, ByteSizeValue.ofBytes(requested)), equalTo(requested));
    }

    /**
     * Assert a request value still splits when the project and cluster values are both -1.
     */
    public void testRequestValueSplitsWhenSettingIsMinusOne() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long requested = between(1, (int) (limit.getBytes() / 2));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.MINUS_ONE),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        if (randomBoolean()) {
            setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.MINUS_ONE));
        }

        assertThat(requestBudgetInBytes(reindexSettings, ByteSizeValue.ofBytes(requested)), equalTo(requested));
    }

    /**
     * Assert an absent request value falls back to the project value over the cluster value.
     */
    public void testAbsentRequestValueFallsBackToProjectValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long quarter = limit.getBytes() / 4;
        long projectValue = between(1, (int) quarter);
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(projectValue + between(1, (int) quarter))),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(projectValue)));

        assertThat(requestBudgetInBytes(reindexSettings, null), equalTo(projectValue));
    }

    /**
     * Assert a request value above half of the coordinating limit is capped at that half and logged at debug.
     */
    @TestLogging(value = "org.elasticsearch.reindex.ReindexSettings:DEBUG", reason = "the cap is logged at debug")
    public void testRequestValueAboveCeilingIsClamped() {
        long ceiling = ByteSizeValue.of(4, ByteSizeUnit.MB).getBytes();
        long requested = ceiling + between(1, 1000);
        ReindexSettings reindexSettings = reindexSettings(
            Settings.EMPTY,
            ByteSizeValue.of(8, ByteSizeUnit.MB),
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );

        assertCappedAndLogged(reindexSettings, ByteSizeValue.ofBytes(requested), requested, ceiling);
    }

    /**
     * Assert a cluster setting update doesn't change what a request value gives for a budget bound before the update.
     */
    public void testClusterValueUpdateDoesNotOverrideRequestValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        long requested = between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            Settings.EMPTY,
            limit,
            TestProjectResolvers.singleProject(randomUniqueProjectId())
        );
        ReindexSettings.BulkBudget budget = reindexSettings.bulkBudgetForCurrentProject();

        long updated = requested + between(1, (int) (limit.getBytes() / 4));
        clusterService.getClusterSettings().applySettings(bulkMaxSize(ByteSizeValue.ofBytes(updated)));

        assertThat(budget.inBytes(ByteSizeValue.ofBytes(requested)), equalTo(requested));
        assertThat(budget.inBytes(null), equalTo(updated));
    }

    private void assertCappedAndLogged(ReindexSettings reindexSettings, long configured, long ceiling) {
        assertCappedAndLogged(reindexSettings, null, configured, ceiling);
    }

    private void assertCappedAndLogged(ReindexSettings reindexSettings, ByteSizeValue requested, long configured, long ceiling) {
        try (var mockLog = MockLog.capture(ReindexSettings.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "bulk size capped",
                    ReindexSettings.class.getCanonicalName(),
                    Level.DEBUG,
                    "[cluster.reindex.bulk_max_size] of [" + configured + "] bytes is capped at [" + ceiling + "] bytes"
                )
            );
            assertThat(requestBudgetInBytes(reindexSettings, requested), equalTo(ceiling));
            mockLog.assertAllExpectationsMatched();
        }
    }

    private static long requestBudgetInBytes(ReindexSettings reindexSettings, ByteSizeValue requested) {
        return reindexSettings.bulkBudgetForCurrentProject().inBytes(requested);
    }

    private static long budgetInBytes(ReindexSettings reindexSettings) {
        return reindexSettings.bulkBudgetForCurrentProject().inBytes(null);
    }

    private static ByteSizeValue randomCoordinatingLimit() {
        return ByteSizeValue.of(between(2, 64), ByteSizeUnit.MB);
    }

    private ThreadPool threadPool;
    private ClusterService clusterService;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopClusterServiceAndThreadPool() {
        if (clusterService != null) {
            clusterService.close();
        }
        terminate(threadPool);
    }

    /**
     * Creates the settings over a real cluster service, whose state can be changed with {@link #setProjectSettings}. The ceiling is
     * half of {@code coordinatingLimit}.
     */
    private ReindexSettings reindexSettings(Settings nodeSettings, ByteSizeValue coordinatingLimit, ProjectResolver projectResolver) {
        ClusterSettings clusterSettings = new ClusterSettings(
            nodeSettings,
            Sets.union(
                ClusterSettings.BUILT_IN_CLUSTER_SETTINGS,
                Set.of(
                    ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING,
                    ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING,
                    ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING
                )
            )
        );
        clusterService = ClusterServiceUtils.createClusterService(threadPool, clusterSettings);
        return new ReindexSettings(clusterService, indexingPressure(coordinatingLimit), projectResolver);
    }

    private void setProjectSettings(ProjectId projectId, Settings settings) {
        ProjectStateRegistry registry = ProjectStateRegistry.builder(clusterService.state())
            .putProjectSettings(projectId, settings)
            .build();
        ClusterServiceUtils.setState(
            clusterService,
            ClusterState.builder(clusterService.state()).putCustom(ProjectStateRegistry.TYPE, registry).build()
        );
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
