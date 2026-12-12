/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.action.admin.cluster.settings.ClusterUpdateSettingsRequestBuilder;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.datastreams.GetDataStreamAction;
import org.elasticsearch.action.datastreams.lifecycle.ErrorEntry;
import org.elasticsearch.action.datastreams.lifecycle.PutDataStreamLifecycleAction;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamLifecycle;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.datastreams.lifecycle.DataStreamLifecycleService;
import org.elasticsearch.dlm.DataStreamLifecycleErrorStore;
import org.elasticsearch.index.Index;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.cluster.metadata.ClusterChangedEventUtils.indicesCreated;
import static org.elasticsearch.cluster.metadata.DataStreamTestHelper.backingIndexEqualTo;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class DataStreamLifecycleDownsampleIT extends DownsamplingIntegTestCase {
    public static final int DOC_COUNT = 25_000;
    private final DownsamplingOperationsMonitor monitor = new DownsamplingOperationsMonitor();

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        settings.put(DataStreamLifecycleService.DATA_STREAM_LIFECYCLE_POLL_INTERVAL, "1s");
        // We increase the poll interval to ensure that the end_time will not be updated during a test.
        // Most tests are using hardcoded timestamps to facilitate quicker operation execution
        settings.put(DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL.getKey(), "10m");
        return settings.build();
    }

    public void testDownsampling() throws Exception {
        String dataStreamName = "metrics-foo";

        DownsampleConfig.SamplingMethod downsamplingMethod = randomSamplingMethod();
        DataStreamLifecycle.Template lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(downsamplingMethod)
            .downsamplingRounds(
                List.of(
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), new DateHistogramInterval("5m")),
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueSeconds(10), new DateHistogramInterval("10m"))
                )
            )
            .buildTemplate();

        setupTSDBDataStreamAndIngestDocs(
            dataStreamName,
            "1986-01-08T23:40:53.384Z",
            "2022-01-08T23:40:53.384Z",
            lifecycle,
            DOC_COUNT,
            "1990-09-09T18:00:00"
        );

        List<String> backingIndices = getDataStreamBackingIndexNames(dataStreamName);
        String firstGenerationBackingIndex = backingIndices.get(0);
        String fiveMinuteDownsampleIndex = "downsample-5m-" + firstGenerationBackingIndex;
        String tenMinuteDownsampleIndex = "downsample-10m-" + firstGenerationBackingIndex;

        Set<String> witnessedDownsamplingIndices = new HashSet<>();
        clusterService().addListener(event -> {
            if (indicesCreated(event).contains(fiveMinuteDownsampleIndex)
                || event.indicesDeleted().stream().anyMatch(index -> index.getName().equals(fiveMinuteDownsampleIndex))) {
                witnessedDownsamplingIndices.add(fiveMinuteDownsampleIndex);
            }
            if (indicesCreated(event).contains(tenMinuteDownsampleIndex)) {
                witnessedDownsamplingIndices.add(tenMinuteDownsampleIndex);
            }
        });
        // before we rollover we update the index template to remove the start/end time boundaries (they're there just to ease with
        // testing, so DSL doesn't have to wait for the end_time to lapse)
        putTSDBIndexTemplate(dataStreamName, null, null, lifecycle);

        client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)).actionGet();

        assertBusy(() -> {
            // first downsampling round
            assertThat(witnessedDownsamplingIndices.contains(fiveMinuteDownsampleIndex), is(true));
        }, 30, TimeUnit.SECONDS);

        assertBusy(() -> {
            assertThat(witnessedDownsamplingIndices.size(), is(2));
            assertThat(witnessedDownsamplingIndices.contains(fiveMinuteDownsampleIndex), is(true));
            assertThat(witnessedDownsamplingIndices.contains(tenMinuteDownsampleIndex), is(true));
        }, 30, TimeUnit.SECONDS);

        assertBusy(() -> {
            List<String> dsBackingIndices = getDataStreamBackingIndexNames(dataStreamName);

            assertThat(dsBackingIndices.size(), is(2));
            String writeIndex = dsBackingIndices.get(1);
            assertThat(writeIndex, backingIndexEqualTo(dataStreamName, 2));
            // the last downsampling round must remain in the data stream
            assertThat(dsBackingIndices.get(0), is(tenMinuteDownsampleIndex));
            assertThat(indexExists(fiveMinuteDownsampleIndex), is(false));
        }, 30, TimeUnit.SECONDS);
        assertDownsamplingMethod(downsamplingMethod, tenMinuteDownsampleIndex);
    }

    public void testDownsamplingOnlyExecutesTheLastMatchingRound() throws Exception {
        String dataStreamName = "metrics-bar";

        DownsampleConfig.SamplingMethod downsamplingMethod = randomSamplingMethod();
        DataStreamLifecycle.Template lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(downsamplingMethod)
            .downsamplingRounds(
                List.of(
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), new DateHistogramInterval("5m")),
                    // data stream lifecycle runs every 1 second, so by the time we forcemerge the backing index it would've been at
                    // least 2 seconds since rollover. only the 10 seconds round should be executed.
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(10), new DateHistogramInterval("10m"))
                )
            )
            .buildTemplate();
        setupTSDBDataStreamAndIngestDocs(
            dataStreamName,
            "1986-01-08T23:40:53.384Z",
            "2022-01-08T23:40:53.384Z",
            lifecycle,
            DOC_COUNT,
            "1990-09-09T18:00:00"
        );

        List<String> backingIndices = getDataStreamBackingIndexNames(dataStreamName);
        String firstGenerationBackingIndex = backingIndices.get(0);
        String fiveMinuteDownsampleIndex = "downsample-5m-" + firstGenerationBackingIndex;
        String tenMinuteDownsampleIndex = "downsample-10m-" + firstGenerationBackingIndex;

        Set<String> witnessedDownsamplingIndices = new HashSet<>();
        clusterService().addListener(event -> {
            if (indicesCreated(event).contains(fiveMinuteDownsampleIndex)
                || event.indicesDeleted().stream().anyMatch(index -> index.getName().equals(fiveMinuteDownsampleIndex))) {
                witnessedDownsamplingIndices.add(fiveMinuteDownsampleIndex);
            }
            if (indicesCreated(event).contains(tenMinuteDownsampleIndex)) {
                witnessedDownsamplingIndices.add(tenMinuteDownsampleIndex);
            }
        });
        // before we rollover we update the index template to remove the start/end time boundaries (they're there just to ease with
        // testing, so DSL doesn't have to wait for the end_time to lapse)
        putTSDBIndexTemplate(dataStreamName, null, null, lifecycle);
        client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)).actionGet();

        assertBusy(() -> {
            assertThat(witnessedDownsamplingIndices.size(), is(1));
            // only the ten seconds downsample round should've been executed
            assertThat(witnessedDownsamplingIndices.contains(tenMinuteDownsampleIndex), is(true));
        }, 30, TimeUnit.SECONDS);

        assertBusy(() -> {
            List<String> dsBackingIndices = getDataStreamBackingIndexNames(dataStreamName);

            assertThat(dsBackingIndices.size(), is(2));
            String writeIndex = dsBackingIndices.get(1);
            assertThat(writeIndex, backingIndexEqualTo(dataStreamName, 2));
            assertThat(dsBackingIndices.get(0), is(tenMinuteDownsampleIndex));
        }, 30, TimeUnit.SECONDS);
        assertDownsamplingMethod(downsamplingMethod, tenMinuteDownsampleIndex);
    }

    public void testUpdateDownsampleRound() throws Exception {
        // we'll test updating the data lifecycle to add an earlier downsampling round to an already executed lifecycle
        // we expect the earlier round to be ignored
        String dataStreamName = "metrics-baz";

        DownsampleConfig.SamplingMethod downsamplingMethod = randomSamplingMethod();
        DataStreamLifecycle.Template lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(downsamplingMethod)
            .downsamplingRounds(
                List.of(
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), new DateHistogramInterval("5m")),
                    // data stream lifecycle runs every 1 second, so by the time we forcemerge the backing index it would've been at
                    // least 2 seconds since rollover. Only the 10 seconds round should be executed.
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(10), new DateHistogramInterval("10m"))
                )
            )
            .buildTemplate();

        setupTSDBDataStreamAndIngestDocs(
            dataStreamName,
            "1986-01-08T23:40:53.384Z",
            "2022-01-08T23:40:53.384Z",
            lifecycle,
            DOC_COUNT,
            "1990-09-09T18:00:00"
        );

        List<String> backingIndices = getDataStreamBackingIndexNames(dataStreamName);
        String firstGenerationBackingIndex = backingIndices.get(0);
        String oneSecondDownsampleIndex = "downsample-5m-" + firstGenerationBackingIndex;
        String tenSecondsDownsampleIndex = "downsample-10m-" + firstGenerationBackingIndex;

        Set<String> witnessedDownsamplingIndices = new HashSet<>();
        clusterService().addListener(event -> {
            if (indicesCreated(event).contains(oneSecondDownsampleIndex)
                || event.indicesDeleted().stream().anyMatch(index -> index.getName().equals(oneSecondDownsampleIndex))) {
                witnessedDownsamplingIndices.add(oneSecondDownsampleIndex);
            }
            if (indicesCreated(event).contains(tenSecondsDownsampleIndex)) {
                witnessedDownsamplingIndices.add(tenSecondsDownsampleIndex);
            }
        });
        // before we rollover we update the index template to remove the start/end time boundaries (they're there just to ease with
        // testing so DSL doesn't have to wait for the end_time to lapse)
        putTSDBIndexTemplate(dataStreamName, null, null, lifecycle);
        safeGet(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)));

        assertBusy(() -> {
            assertThat(witnessedDownsamplingIndices.size(), is(1));
            // only the ten seconds downsample round should've been executed
            assertThat(witnessedDownsamplingIndices.contains(tenSecondsDownsampleIndex), is(true));
        }, 30, TimeUnit.SECONDS);

        assertBusy(() -> {
            List<String> dsBackingIndices = getDataStreamBackingIndexNames(dataStreamName);
            assertThat(dsBackingIndices.size(), is(2));
            String writeIndex = dsBackingIndices.get(1);
            assertThat(writeIndex, backingIndexEqualTo(dataStreamName, 2));
            assertThat(dsBackingIndices.get(0), is(tenSecondsDownsampleIndex));
        }, 30, TimeUnit.SECONDS);

        // update the lifecycle so that it only has one round, for the same `after` parameter as before, but a different interval
        // the different interval should yield a different downsample index name so we expect the data stream lifecycle to get the previous
        // `10m` interval downsample index, downsample it to `20m` and replace it in the data stream instead of the `10m` one.
        DataStreamLifecycle updatedLifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingRounds(
                List.of(new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(10), new DateHistogramInterval("20m")))
            )
            .build();
        assertAcked(
            client().execute(
                PutDataStreamLifecycleAction.INSTANCE,
                new PutDataStreamLifecycleAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new String[] { dataStreamName },
                    updatedLifecycle
                )
            )
        );

        String thirtySecondsDownsampleIndex = "downsample-20m-" + firstGenerationBackingIndex;

        assertBusy(() -> {
            assertThat(indexExists(tenSecondsDownsampleIndex), is(false));

            List<String> dsBackingIndices = getDataStreamBackingIndexNames(dataStreamName);
            assertThat(dsBackingIndices.size(), is(2));
            String writeIndex = dsBackingIndices.get(1);
            assertThat(writeIndex, backingIndexEqualTo(dataStreamName, 2));
            assertThat(dsBackingIndices.get(0), is(thirtySecondsDownsampleIndex));
        }, 30, TimeUnit.SECONDS);
        assertDownsamplingMethod(downsamplingMethod, thirtySecondsDownsampleIndex);
    }

    /**
     * This test ensures that when we change the sampling method, the already downsampled indices will use the original sampling method,
     * while the raw data ones will be downsampled with the most recent configuration.
     * To achieve that, we set the following test:
     * 1. Create a data stream that is downsampled with a sampling method.
     * 2. Rollover and wait for the downsampling to occur
     * 3. Double the downsample interval (so it can downsample the first index as well) and change the sampling method.
     * 4. Rollover and wait for both indices to be downsampled with the new interval
     * 5. Check that the indices have been downsampled with the correct method.
     */
    public void testUpdateDownsampleSamplingMode() throws Exception {
        String dataStreamName = "metrics-baz";
        DownsampleConfig.SamplingMethod initialSamplingMethod = randomBoolean()
            ? null
            : randomFrom(DownsampleConfig.SamplingMethod.values());
        DownsampleConfig.SamplingMethod updatedSamplingMethod = initialSamplingMethod == DownsampleConfig.SamplingMethod.LAST_VALUE
            ? (randomBoolean() ? null : DownsampleConfig.SamplingMethod.AGGREGATE)
            : DownsampleConfig.SamplingMethod.LAST_VALUE;

        DataStreamLifecycle.Template lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(initialSamplingMethod)
            .downsamplingRounds(
                List.of(new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(10), new DateHistogramInterval("5m")))
            )
            .buildTemplate();

        // Start and end time there just to ease with testing, so DLM doesn't have to wait for the end_time to lapse
        // Creating the first backing index.
        setupTSDBDataStreamAndIngestDocs(
            dataStreamName,
            "1986-01-08T23:40:53.384Z",
            "2022-01-08T23:40:53.384Z",
            lifecycle,
            DOC_COUNT,
            "1990-09-09T18:00:00"
        );

        // before we roll over, we update the index template to have new start/end time boundaries
        // Creating the second backing index.
        putTSDBIndexTemplate(dataStreamName, "2022-01-08T23:40:53.384Z", "2023-01-08T23:40:53.384Z", lifecycle);
        RolloverResponse rolloverResponse = safeGet(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)));
        assertTrue(rolloverResponse.isRolledOver());
        String firstBackingIndex = rolloverResponse.getOldIndex();
        String secondBackingIndex = rolloverResponse.getNewIndex();
        indexDocuments(dataStreamName, randomIntBetween(1, 1000), "2022-01-08T23:50:00");

        // Ensure that the first backing index has been downsampled
        awaitClusterState(clusterState -> {
            final var dataStream = clusterState.metadata().getProject().dataStreams().get(dataStreamName);
            if (dataStream == null) {
                return false;
            }
            return dataStream.getIndices().size() > 1 && dataStream.getIndices().getFirst().getName().startsWith("downsample-");
        });
        assertDownsamplingMethod(initialSamplingMethod, "downsample-5m-" + firstBackingIndex);
        // We change the sampling method, but also we double the downsampling interval. We expect the data stream lifecycle to get the
        // previous `5m` interval downsampled index, downsample it to `10m` and replace it in the data stream with the `5m` one.
        DataStreamLifecycle updatedLifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(updatedSamplingMethod)
            .downsamplingRounds(
                List.of(new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(5), new DateHistogramInterval("10m")))
            )
            .build();
        assertAcked(
            client().execute(
                PutDataStreamLifecycleAction.INSTANCE,
                new PutDataStreamLifecycleAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new String[] { dataStreamName },
                    updatedLifecycle
                )
            )
        );

        // We roll over one more time, so the second backing index will be eligible for downsampling
        putTSDBIndexTemplate(dataStreamName, null, null, lifecycle);
        rolloverResponse = safeGet(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)));
        assertTrue(rolloverResponse.isRolledOver());
        String downsampledPrefix = "downsample-10m-";
        awaitClusterState(clusterState -> {
            ProjectMetadata projectMetadata = clusterState.metadata().getProject();
            final var dataStream = projectMetadata.dataStreams().get(dataStreamName);
            if (dataStream == null) {
                return false;
            }
            return dataStream.getIndices().size() > 2
                && dataStream.getIndices().stream().filter(index -> index.getName().startsWith(downsampledPrefix)).count() == 2;
        });
        assertDownsamplingMethod(initialSamplingMethod, downsampledPrefix + firstBackingIndex);
        assertDownsamplingMethod(updatedSamplingMethod, downsampledPrefix + secondBackingIndex);
    }

    public void testDownsamplingTriggersOnlyUpToMaxIndices() throws Exception {
        try {
            assertAcked(
                new ClusterUpdateSettingsRequestBuilder(client(), TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(
                    Settings.builder()
                        .put(DataStreamLifecycleService.DATA_STREAM_MAX_DOWNSAMPLING_INDICES_IN_PROGRESS_SETTING.getKey(), "1")
                ).execute()
            );

            DataStreamLifecycleService dlm = internalCluster().getCurrentMasterNodeInstance(DataStreamLifecycleService.class);
            DataStreamLifecycleErrorStore dlmErrorStore = dlm.getErrorStore();
            String dataStreamName = "metrics-foo";

            DownsampleConfig.SamplingMethod downsamplingMethod = randomSamplingMethod();
            DataStreamLifecycle lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
                .downsamplingMethod(downsamplingMethod)
                .downsamplingRounds(
                    List.of(new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), new DateHistogramInterval("5m")))
                )
                .build();

            // The template has start and end time, so we do not have to wait for lookahead to pass.
            setupTSDBDataStreamAndIngestDocs(
                dataStreamName,
                "1990-01-08T23:40:53.384Z",
                "2022-01-08T23:40:53.384Z",
                null,
                DOC_COUNT,
                "1990-09-09T18:00:00"
            );

            // We change the template to ensure we will get another backing index with a rollover
            putTSDBIndexTemplate(dataStreamName, "2022-01-08T23:40:53.384Z", "2023-01-08T23:40:53.384Z", null);
            assertAcked(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)));

            // finally, we create one last write index
            putTSDBIndexTemplate(dataStreamName, null, null, null);
            assertAcked(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null)));

            // We have 2 backing indices that are eligible for downsampling.
            List<Index> backingIndices = getBackingIndices(dataStreamName);
            assertThat(backingIndices.size(), is(3));
            // Marking nodes for shutdown will stop the downsampling task from being assigned and will give us time to assert correctness
            markNodesForShutdown();

            // Set the lifecycle
            assertAcked(
                client().execute(
                    PutDataStreamLifecycleAction.INSTANCE,
                    new PutDataStreamLifecycleAction.Request(
                        TEST_REQUEST_TIMEOUT,
                        TEST_REQUEST_TIMEOUT,
                        new String[] { dataStreamName },
                        lifecycle
                    )
                )
            );
            AtomicReference<ProjectId> projectId = new AtomicReference<>();
            AtomicReference<Index> downsampledIndex = new AtomicReference<>();
            // Check there is a single downsampling task each time.
            awaitClusterState(clusterState -> {
                ProjectMetadata projectMetadata = clusterState.metadata().getProject();
                projectId.set(projectMetadata.id());
                Set<Index> activelyDownsampledIndexNames = monitor.getActivelyDownsampledIndexNames(projectMetadata);
                assertThat(activelyDownsampledIndexNames.size(), lessThanOrEqualTo(1));
                if (activelyDownsampledIndexNames.size() == 1) {
                    downsampledIndex.set(activelyDownsampledIndexNames.iterator().next());
                    return true;
                }
                return false;
            });
            assertThat(downsampledIndex.get(), notNullValue());
            Index throttledIndex = backingIndices.getFirst().equals(downsampledIndex.get())
                ? backingIndices.get(1)
                : backingIndices.getFirst();
            assertBusy(() -> {
                ErrorEntry error = dlmErrorStore.getError(projectId.get(), throttledIndex);
                assertThat(error, notNullValue());
                assertThat(error.error(), containsString("has reached the maximum number of downsampling operations"));
            });

            unmarkNodesForShutdown();
            awaitClusterState(clusterState -> {
                ProjectMetadata projectMetadata = clusterState.projectState(projectId.get()).metadata();
                Set<Index> activelyDownsampledIndexNames = monitor.getActivelyDownsampledIndexNames(projectMetadata);
                assertThat(activelyDownsampledIndexNames.size(), lessThanOrEqualTo(1));
                return activelyDownsampledIndexNames.contains(throttledIndex)
                    || projectMetadata.hasIndex("downsample-5m-" + throttledIndex.getName());
            });
            assertThat(dlmErrorStore.getError(projectId.get(), throttledIndex), nullValue());
            // Verify both tasks are finished and cleared
            awaitClusterState(clusterState -> {
                ProjectMetadata projectMetadata = clusterState.metadata().getProject();
                Set<Index> activelyDownsampledIndexNames = monitor.getActivelyDownsampledIndexNames(projectMetadata);
                return activelyDownsampledIndexNames.isEmpty();
            });
        } finally {
            // tear down
            assertAcked(
                new ClusterUpdateSettingsRequestBuilder(client(), TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).setPersistentSettings(
                    Settings.builder().putNull(DataStreamLifecycleService.DATA_STREAM_MAX_DOWNSAMPLING_INDICES_IN_PROGRESS_SETTING.getKey())
                ).execute()
            );
            unmarkNodesForShutdown();
        }
    }

    /**
     * When the downsample index DLM wants to create exists because it was created for another source index, the downsample API rejects
     * the request. DLM must record that error, and the failure must not prevent DLM from deleting the backing index once it exceeds the
     * retention.
     */
    public void testDownsamplingFailsWhenTargetBelongsToAnotherSourceAndThenContinues() throws Exception {
        String dataStreamName = "metrics-existing-target";
        String differentSource = "different-source";
        DateHistogramInterval firstInterval = new DateHistogramInterval("5m");
        DateHistogramInterval secondInterval = new DateHistogramInterval("15m");

        // The time bounds are in the past, so the first backing index is eligible as soon as it is rolled over
        setupTSDBDataStreamAndIngestDocs(
            dataStreamName,
            "1986-01-08T23:40:53.384Z",
            "2022-01-08T23:40:53.384Z",
            null,
            DOC_COUNT,
            "1990-09-09T18:00:00"
        );
        putTSDBIndexTemplate(dataStreamName, null, null, null);
        assertTrue(safeGet(client().execute(RolloverAction.INSTANCE, new RolloverRequest(dataStreamName, null))).isRolledOver());
        ProjectMetadata project = clusterService().state().metadata().getProject();
        Index backingIndex = project.dataStreams().get(dataStreamName).getIndices().getFirst();
        String targetIndex = "downsample-" + firstInterval + "-" + backingIndex.getName();

        // Downsample an unrelated index into the name DLM will use, so the target exists but belongs to another source
        createReadOnlyTimeSeriesIndex(differentSource, 1, 0, 100);
        assertAcked(
            client().execute(
                DownsampleAction.INSTANCE,
                new DownsampleAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    differentSource,
                    targetIndex,
                    TimeValue.timeValueMinutes(2),
                    new DownsampleConfig(firstInterval, randomSamplingMethod())
                )
            )
        );

        // Downsampling without retention, so we can observe the failure before the backing index gets deleted
        DataStreamLifecycle.DownsamplingRound firstDownsamplingRound = new DataStreamLifecycle.DownsamplingRound(
            TimeValue.ZERO,
            firstInterval
        );
        DataStreamLifecycle.Builder lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingRounds(List.of(firstDownsamplingRound));
        putLifecycle(dataStreamName, lifecycle.build());

        DataStreamLifecycleErrorStore errorStore = internalCluster().getCurrentMasterNodeInstance(DataStreamLifecycleService.class)
            .getErrorStore();
        assertBusy(() -> {
            ErrorEntry error = errorStore.getError(project.id(), backingIndex);
            assertThat(error, notNullValue());
            assertThat(error.error(), containsString("resource_already_exists_exception"));
        }, 30, TimeUnit.SECONDS);
        assertTrue(indexExists(backingIndex.getName()));

        // Maybe downsample further
        if (randomBoolean()) {
            String downsampledIndex = "downsample-" + secondInterval + "-" + backingIndex.getName();
            putLifecycle(
                dataStreamName,
                lifecycle.downsamplingRounds(
                    List.of(firstDownsamplingRound, new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(1), secondInterval))
                ).build()
            );
            awaitClusterState(state -> state.metadata().getProject().hasIndex(downsampledIndex));
        }
        // Now the retention lapses, the backing index must be deleted regardless of the downsampling failure
        putLifecycle(dataStreamName, lifecycle.dataRetention(TimeValue.timeValueSeconds(1)).build());
        awaitClusterState(state -> state.metadata().getProject().dataStreams().get(dataStreamName).getIndices().size() == 1);
    }

    private void putLifecycle(String dataStreamName, DataStreamLifecycle lifecycle) {
        assertAcked(
            client().execute(
                PutDataStreamLifecycleAction.INSTANCE,
                new PutDataStreamLifecycleAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new String[] { dataStreamName },
                    lifecycle
                )
            )
        );
    }

    private List<Index> getBackingIndices(String dataStreamName) {
        GetDataStreamAction.Response response = safeGet(
            client().execute(
                GetDataStreamAction.INSTANCE,
                new GetDataStreamAction.Request(SAFE_AWAIT_TIMEOUT, new String[] { dataStreamName })
            )
        );
        assertThat(response.getDataStreams().size(), equalTo(1));
        DataStream dataStream = response.getDataStreams().getFirst().getDataStream();
        assertThat(dataStream.getName(), equalTo(dataStreamName));
        return dataStream.getIndices();
    }

    private void assertDownsamplingMethod(DownsampleConfig.SamplingMethod downsamplingMethod, String... indexNames) {
        String expected = DownsampleConfig.SamplingMethod.getOrDefault(downsamplingMethod).toString();
        GetSettingsResponse response = safeGet(
            client().admin().indices().getSettings(new GetSettingsRequest(TimeValue.THIRTY_SECONDS).indices(indexNames))
        );
        for (String indexName : indexNames) {
            assertThat(response.getSetting(indexName, IndexMetadata.INDEX_DOWNSAMPLE_METHOD_KEY), equalTo(expected));
        }
    }

    private void markNodesForShutdown() {
        String masterNodeName = internalCluster().getMasterName();
        internalCluster().clusterService(masterNodeName)
            .getMasterService()
            .submitUnbatchedStateUpdateTask("block", new ClusterStateUpdateTask(Priority.IMMEDIATE) {
                @Override
                public ClusterState execute(ClusterState currentState) throws Exception {
                    HashMap<String, SingleNodeShutdownMetadata> shutdownMetadata = new HashMap<>(
                        currentState.metadata().nodeShutdowns().getAll()
                    );
                    for (DiscoveryNode node : currentState.getNodes()) {
                        SingleNodeShutdownMetadata newNodeMetadata = SingleNodeShutdownMetadata.builder()
                            .setNodeId(node.getId())
                            .setNodeEphemeralId(node.getEphemeralId())
                            .setType(SingleNodeShutdownMetadata.Type.RESTART)
                            .setReason("Delay downsampling")
                            .setStartedAtMillis(System.currentTimeMillis())
                            .build();
                        shutdownMetadata.put(node.getId(), newNodeMetadata);
                    }

                    return currentState.copyAndUpdateMetadata(
                        b -> b.putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(shutdownMetadata))
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e.getMessage());
                }
            });
        awaitClusterState(clusterState -> clusterState.metadata().nodeShutdowns().getAll().size() == clusterState.getNodes().size());
    }

    private void unmarkNodesForShutdown() {
        String masterNodeName = internalCluster().getMasterName();
        internalCluster().clusterService(masterNodeName)
            .getMasterService()
            .submitUnbatchedStateUpdateTask("block", new ClusterStateUpdateTask(Priority.IMMEDIATE) {
                @Override
                public ClusterState execute(ClusterState currentState) throws Exception {
                    return currentState.copyAndUpdateMetadata(
                        b -> b.putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(Map.of()))
                    );
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e.getMessage());
                }
            });
        awaitClusterState(clusterState -> clusterState.metadata().nodeShutdowns().getAll().isEmpty());
    }
}
