/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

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
     * Assert the default is -1, which turns splitting off, and that the smallest positive size is accepted.
     */
    public void testBulkMaxSizeSettingDefinition() {
        assertThat(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.EMPTY), equalTo(ByteSizeValue.MINUS_ONE));
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        assertThat(
            ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "1b").build()),
            equalTo(ByteSizeValue.ofBytes(1))
        );
    }

    /**
     * Assert zero is rejected with a message that says to use -1 to turn splitting off, and so is anything below -1.
     */
    public void testBulkMaxSizeSettingRejectsZeroAndBelowMinusOne() {
        String key = ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "0").build())
        );
        assertThat(e.getMessage(), equalTo("[" + key + "] must be -1 to turn off splitting, or at least 1b, but was [0]"));
        expectThrows(
            IllegalArgumentException.class,
            () -> ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.builder().put(key, "-" + between(2, 1000)).build())
        );
    }

    /**
     * Assert a size above half of the coordinating limit is capped at that half, whether it is set cluster-wide or for a project.
     */
    public void testBulkMaxSizeAboveTheCeilingIsCapped() {
        ProjectId projectId = randomUniqueProjectId();
        long ceiling = ByteSizeValue.of(4, ByteSizeUnit.MB).getBytes();
        Settings tooBig = bulkMaxSize(ByteSizeValue.ofBytes(ceiling + between(1, 1000)));
        boolean setForProject = randomBoolean();
        ReindexSettings reindexSettings = reindexSettings(
            setForProject ? Settings.EMPTY : tooBig,
            ByteSizeValue.of(8, ByteSizeUnit.MB),
            TestProjectResolvers.singleProject(projectId)
        );
        if (setForProject) {
            setProjectSettings(projectId, tooBig);
        }

        assertThat(budgetInBytes(reindexSettings), equalTo(ceiling));
    }

    /**
     * Assert a project's own value is used instead of the cluster value, and that -1 turns splitting off for that project.
     */
    public void testProjectValueWinsOverClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        long projectValue = clusterValue + between(1, (int) (limit.getBytes() / 4));
        boolean projectTurnsSplittingOff = randomBoolean();
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        setProjectSettings(
            projectId,
            bulkMaxSize(projectTurnsSplittingOff ? ByteSizeValue.MINUS_ONE : ByteSizeValue.ofBytes(projectValue))
        );

        assertThat(budgetInBytes(reindexSettings), equalTo(projectTurnsSplittingOff ? Long.MAX_VALUE : projectValue));
    }

    /**
     * Assert the cluster value is used when the project has no value of its own, either because it has no entry in the registry or
     * because its settings don't mention the bulk size.
     */
    public void testProjectWithoutValueUsesClusterValue() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId projectId = randomUniqueProjectId();
        long clusterValue = between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        if (randomBoolean()) {
            setProjectSettings(projectId, Settings.builder().put(ReindexSettings.REINDEX_PIT_KEEP_ALIVE_SETTING.getKey(), "1m").build());
        } else {
            setProjectSettings(randomUniqueProjectId(), bulkMaxSize(ByteSizeValue.ofBytes(clusterValue + between(1, 1000))));
        }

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
        long projectValue = clusterValue + between(1, (int) (limit.getBytes() / 4));
        ReindexSettings reindexSettings = reindexSettings(
            bulkMaxSize(ByteSizeValue.ofBytes(clusterValue)),
            limit,
            TestProjectResolvers.singleProject(projectId)
        );
        LongSupplier bulkMaxSize = reindexSettings.bulkMaxSizeForCurrentProject();
        assertThat(bulkMaxSize.getAsLong(), equalTo(clusterValue));

        setProjectSettings(projectId, bulkMaxSize(ByteSizeValue.ofBytes(projectValue)));
        assertThat(bulkMaxSize.getAsLong(), equalTo(projectValue));

        setProjectSettings(projectId, Settings.EMPTY);
        assertThat(bulkMaxSize.getAsLong(), equalTo(clusterValue));
    }

    /**
     * Assert the supplier keeps the project it was created for, because the thread that later reads it may carry a different project.
     */
    public void testBulkMaxSizeStaysBoundToTheProjectItWasCreatedFor() {
        ByteSizeValue limit = randomCoordinatingLimit();
        ProjectId bound = randomUniqueProjectId();
        ProjectId other = randomUniqueProjectId();
        long boundValue = between(1, (int) (limit.getBytes() / 4));
        long otherValue = boundValue + between(1, (int) (limit.getBytes() / 4));
        AtomicReference<ProjectId> current = new AtomicReference<>(bound);
        ReindexSettings reindexSettings = reindexSettings(Settings.EMPTY, limit, TestProjectResolvers.singleProject(current::get));
        setProjectSettings(bound, bulkMaxSize(ByteSizeValue.ofBytes(boundValue)));
        setProjectSettings(other, bulkMaxSize(ByteSizeValue.ofBytes(otherValue)));

        LongSupplier bulkMaxSize = reindexSettings.bulkMaxSizeForCurrentProject();
        current.set(other);

        assertThat(bulkMaxSize.getAsLong(), equalTo(boundValue));
        assertThat(reindexSettings.bulkMaxSizeForCurrentProject().getAsLong(), equalTo(otherValue));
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
     * Assert the cluster value is used when the project's value can't be read.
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
            Settings.builder().put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), randomFrom("garbage", "-2")).build()
        );

        assertThat(budgetInBytes(reindexSettings), equalTo(clusterValue));
    }

    /**
     * Assert the no-arg constructor, which enrich reindex uses, never splits.
     */
    public void testNoArgSettingsNeverSplit() {
        assertThat(budgetInBytes(new ReindexSettings()), equalTo(Long.MAX_VALUE));
    }

    private static long budgetInBytes(ReindexSettings reindexSettings) {
        return reindexSettings.bulkMaxSizeForCurrentProject().getAsLong();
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
