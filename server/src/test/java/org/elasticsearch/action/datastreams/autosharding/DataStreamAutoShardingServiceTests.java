/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.datastreams.autosharding;

import org.elasticsearch.action.admin.indices.rollover.MaxAgeCondition;
import org.elasticsearch.action.admin.indices.rollover.RolloverInfo;
import org.elasticsearch.action.admin.indices.stats.CommonStats;
import org.elasticsearch.action.admin.indices.stats.IndexStats;
import org.elasticsearch.action.admin.indices.stats.ShardStats;
import org.elasticsearch.action.datastreams.autosharding.DataStreamAutoShardingService.Decision;
import org.elasticsearch.action.datastreams.autosharding.DataStreamAutoShardingService.WriteLoadMetric;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamAutoShardingEvent;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadataStats;
import org.elasticsearch.cluster.metadata.IndexWriteLoad;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.IndexingStats;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.action.datastreams.autosharding.AutoShardingResult.NOT_APPLICABLE_RESULT;
import static org.elasticsearch.action.datastreams.autosharding.AutoShardingType.COOLDOWN_PREVENTED_DECREASE;
import static org.elasticsearch.action.datastreams.autosharding.AutoShardingType.COOLDOWN_PREVENTED_INCREASE;
import static org.elasticsearch.action.datastreams.autosharding.AutoShardingType.DECREASE_SHARDS;
import static org.elasticsearch.action.datastreams.autosharding.AutoShardingType.INCREASE_SHARDS;
import static org.elasticsearch.action.datastreams.autosharding.AutoShardingType.NO_CHANGE_REQUIRED;
import static org.elasticsearch.action.datastreams.autosharding.DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_DECREASE_SHARDS_LOAD_METRIC;
import static org.elasticsearch.action.datastreams.autosharding.DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_INCREASE_SHARDS_LOAD_METRIC;
import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

public class DataStreamAutoShardingServiceTests extends ESTestCase {

    private static final int MIN_WRITE_THREADS = 2;
    private static final int MAX_WRITE_THREADS = 32;
    private static final String UNMANAGED_SYSTEM_DATA_STREAM = ".test-unmanaged";

    private ClusterSettings clusterSettings;
    private ClusterService clusterService;
    private ThreadPool threadPool;
    private SystemIndices systemIndices;
    private List<Decision> decisionsLogged;
    private DataStreamAutoShardingService service;
    private long now;
    private String dataStreamName;

    @Before
    public void setupService() {
        threadPool = new TestThreadPool(getTestName());
        systemIndices = unmanagedSystemDataStreamIndices();
        Set<Setting<?>> builtInClusterSettings = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        builtInClusterSettings.add(
            Setting.boolSetting(
                DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_ENABLED,
                false,
                Setting.Property.Dynamic,
                Setting.Property.NodeScope
            )
        );
        clusterSettings = new ClusterSettings(Settings.EMPTY, builtInClusterSettings);
        clusterService = createClusterService(threadPool, clusterSettings);
        now = System.currentTimeMillis();
        decisionsLogged = new ArrayList<>();
        service = new DataStreamAutoShardingService(
            Settings.builder().put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_ENABLED, true).build(),
            clusterService,
            systemIndices,
            () -> now,
            decisionsLogged::add
        );
        service.init();
        dataStreamName = randomAlphaOfLengthBetween(10, 100);
        logger.info("-> data stream name is [{}]", dataStreamName);
    }

    @After
    public void cleanup() {
        clusterService.close();
        threadPool.shutdownNow();
    }

    public void testCalculateValidations() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 3000, now - 2000, now - 1000),
            getWriteLoad(1, 2.0, 9999.0, 9999.0),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        {
            // autosharding disabled
            DataStreamAutoShardingService disabledAutoshardingService = new DataStreamAutoShardingService(
                Settings.EMPTY,
                clusterService,
                systemIndices,
                System::currentTimeMillis
            );

            AutoShardingResult autoShardingResult = disabledAutoshardingService.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(1, 9999.0, 9999.0, 2.0)
            );
            assertThat(autoShardingResult, is(NOT_APPLICABLE_RESULT));
        }

        {
            // null stats passed
            AutoShardingResult autoShardingResult = service.calculate(state.projectState(projectId), dataStream, null);
            assertThat(autoShardingResult, is(NOT_APPLICABLE_RESULT));
        }
    }

    public void testCalculateIncreaseShardingRecommendations_noPreviousShardingEvent() {
        // the input is a data stream with 5 backing indices with 1 shard each
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 10_000, now - 7000, now - 5000, now - 2000, now - 1000),
            getWriteLoad(1, 9999.0, 9999.0, 9999.0), // not used for increase calculation
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 9999.0, 9999.0, 2.5)
        );
        assertThat(autoShardingResult.type(), is(INCREASE_SHARDS));
        // no pre-existing scaling event so the cool down must be zero
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
        assertThat(autoShardingResult.targetNumberOfShards(), is(3));
    }

    public void testCalculateIncreaseShardingRecommendations_preventedByCooldown() {
        // the input is a data stream with 5 backing indices with 1 shard each
        // let's add a pre-existing sharding event so that we'll return some cool down period that's preventing an INCREASE_SHARDS
        // event so the result type we're expecting is COOLDOWN_PREVENTED_INCREASE
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);

        // generation 4 triggered an auto sharding event to 2 shards
        DataStreamAutoShardingEvent autoShardingEvent = new DataStreamAutoShardingEvent(
            DataStream.getDefaultBackingIndexName(dataStreamName, 4),
            2,
            now - 1005
        );
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 10_000, now - 7000, now - 5000, now - 2000, now - 1000),
            getWriteLoad(1, 9999.0, 9999.0, 9999.0), // not used for increase calculation
            autoShardingEvent
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 9999.0, 9999.0, 2.5)
        );
        assertThat(autoShardingResult.type(), is(COOLDOWN_PREVENTED_INCREASE));
        // no pre-existing scaling event so the cool down must be zero
        assertThat(autoShardingResult.targetNumberOfShards(), is(3));
        // it's been 1005 millis since the last auto sharding event and the cool down is 270 seconds (270_000 millis)
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.timeValueMillis(268995)));
    }

    public void testCalculateIncreaseShardingRecommendations_notPreventedByPreviousIncrease() {
        // the input is a data stream with 5 backing indices with 1 shard each
        // let's test a subsequent increase in the number of shards after a previous auto sharding event
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        // generation 3 triggered an increase in shards event to 2 shards
        DataStreamAutoShardingEvent autoShardingEvent = new DataStreamAutoShardingEvent(
            DataStream.getDefaultBackingIndexName(dataStreamName, 4),
            2,
            now - 2_000_100
        );
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 10_000_000, now - 7_000_000, now - 2_000_000, now - 1_000_000, now - 1000),
            getWriteLoad(1, 9999.0, 9999.0, 9999.0), // not used for increase calculation
            autoShardingEvent
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 9999.0, 9999.0, 2.5)
        );
        assertThat(autoShardingResult.type(), is(INCREASE_SHARDS));
        // no pre-existing scaling event so the cool down must be zero
        assertThat(autoShardingResult.targetNumberOfShards(), is(3));
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
    }

    public void testCalculateIncreaseShardingRecommendations_usingRecentWriteLoad() {
        // Repeated testCalculateIncreaseShardingRecommendations_noPreviousShardingEvent but with RECENT rather than PEAK write load
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 10_000, now - 7000, now - 5000, now - 2000, now - 1000),
            getWriteLoad(1, 9999.0, 9999.0, 9999.0), // not used for increase calculation
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        doWithMetricSelection(DATA_STREAMS_AUTO_SHARDING_INCREASE_SHARDS_LOAD_METRIC, WriteLoadMetric.RECENT, () -> {
            AutoShardingResult autoShardingResult = service.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(1, 9999.0, 2.5, 9999.0)
            );
            assertThat(autoShardingResult.type(), is(INCREASE_SHARDS));
            // no pre-existing scaling event so the cool down must be zero
            assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
            assertThat(autoShardingResult.targetNumberOfShards(), is(3));
        });
    }

    public void testCalculateIncreaseShardingRecommendations_usingAllTimeWriteLoad() {
        // Repeated testCalculateIncreaseShardingRecommendations_noPreviousShardingEvent but with ALL_TIME rather than PEAK write load
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 10_000, now - 7000, now - 5000, now - 2000, now - 1000),
            getWriteLoad(1, 9999.0, 9999.0, 9999.0), // not used for increase calculation
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        doWithMetricSelection(DATA_STREAMS_AUTO_SHARDING_INCREASE_SHARDS_LOAD_METRIC, WriteLoadMetric.ALL_TIME, () -> {
            AutoShardingResult autoShardingResult = service.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(1, 2.5, 9999.0, 9999.0)
            );
            assertThat(autoShardingResult.type(), is(INCREASE_SHARDS));
            // no pre-existing scaling event so the cool down must be zero
            assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
            assertThat(autoShardingResult.targetNumberOfShards(), is(3));
        });
    }

    public void testCalculateDecreaseShardingRecommendations_dataStreamNotOldEnough() {
        // the input is a data stream with 5 backing indices with 3 shards each
        // testing a decrease shards events prevented by the cool down period not lapsing due to the oldest generation index being
        // "too new" (i.e. the cool down period hasn't lapsed since the oldest generation index)
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(now - 10_000, now - 7000, now - 5000, now - 2000, now - 1000),
            getWriteLoad(3, 9999.0, 9999.0, 0.25),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 1.0 / 3)
        );
        // the cooldown period for the decrease shards event hasn't lapsed since the data stream was created
        assertThat(autoShardingResult.type(), is(COOLDOWN_PREVENTED_DECREASE));
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.timeValueMillis(TimeValue.timeValueDays(3).millis() - 10_000)));
        // based on the write load of 0.75 we should be reducing the number of shards to 1
        assertThat(autoShardingResult.targetNumberOfShards(), is(1));
    }

    public void testCalculateDecreaseShardingRecommendations_noPreviousShardingEvent() {
        // the input is a data stream with 5 backing indices with 3 shards each
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(),
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 9999.0, 9999.0, 0.333),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 1.0 / 3)
        );
        assertThat(autoShardingResult.type(), is(DECREASE_SHARDS));
        assertThat(autoShardingResult.targetNumberOfShards(), is(1));
        // no pre-existing auto sharding event however we have old enough backing indices (older than the cooldown period) so we can
        // make a decision to reduce the number of shards
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
    }

    public void testCalculateDecreaseShardingRecommendations_notPreventedByPreviousDecrease() {
        // the input is a data stream with 5 backing indices with 3 shards each
        // let's test a decrease in number of shards after a previous decrease event
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        // generation 2 triggered a decrease in shards event to 2 shards
        DataStreamAutoShardingEvent autoShardingEvent = new DataStreamAutoShardingEvent(
            DataStream.getDefaultBackingIndexName(dataStreamName, 2),
            2,
            now - TimeValue.timeValueDays(4).getMillis()
        );
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(), // triggers auto sharding event
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 9999.0, 9999.0, 0.333),
            autoShardingEvent
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 1.0 / 3)
        );
        assertThat(autoShardingResult.type(), is(DECREASE_SHARDS));
        assertThat(autoShardingResult.targetNumberOfShards(), is(1));
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
    }

    public void testCalculateDecreaseShardingRecommendations_preventedByCooldown() {
        // the input is a data stream with 5 backing indices with 3 shards each
        // let's test a decrease in number of shards that's prevented by the cool down period due to a previous sharding event
        // the expected result type here is COOLDOWN_PREVENTED_DECREASE
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        // generation 2 triggered a decrease in shards event to 2 shards
        DataStreamAutoShardingEvent autoShardingEvent = new DataStreamAutoShardingEvent(
            DataStream.getDefaultBackingIndexName(dataStreamName, 2),
            2,
            now - TimeValue.timeValueDays(2).getMillis()
        );
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(), // triggers auto sharding event
                now - TimeValue.timeValueDays(1).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 9999.0, 9999.0, 0.25),
            autoShardingEvent
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 1.0 / 3)
        );
        assertThat(autoShardingResult.type(), is(COOLDOWN_PREVENTED_DECREASE));
        assertThat(autoShardingResult.targetNumberOfShards(), is(1));
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.timeValueDays(1)));
    }

    public void testCalculateDecreaseShardingRecommendations_noChangeRequired() {
        // the input is a data stream with 5 backing indices with 3 shards each
        // no change required
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        // generation 2 triggered a decrease in shards event to 2 shards
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(),
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 1.333, 9999.0, 9999.0),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 4.0 / 3)
        );
        assertThat(autoShardingResult.type(), is(NO_CHANGE_REQUIRED));
        assertThat(autoShardingResult.targetNumberOfShards(), is(3));
        assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
    }

    public void testCalculateDecreaseShardingRecommendations_usingRecentWriteLoad() {
        // Repeated testCalculateDecreaseShardingRecommendations_noPreviousShardingEvent but with RECENT rather than PEAK write load
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(),
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 9999.0, 0.333, 9999.0),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        doWithMetricSelection(DATA_STREAMS_AUTO_SHARDING_DECREASE_SHARDS_LOAD_METRIC, WriteLoadMetric.RECENT, () -> {
            AutoShardingResult autoShardingResult = service.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(3, 9999.0, 1.0 / 3, 0.5 / 3)
            );
            assertThat(autoShardingResult.type(), is(DECREASE_SHARDS));
            assertThat(autoShardingResult.targetNumberOfShards(), is(1));
            assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
        });
    }

    public void testCalculateDecreaseShardingRecommendations_usingAllTimeWriteLoad() {
        // Repeated testCalculateDecreaseShardingRecommendations_noPreviousShardingEvent but with ALL_TIME rather than PEAK write load
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(),
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(3, 9999.0, 9999.0, 0.333),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        doWithMetricSelection(DATA_STREAMS_AUTO_SHARDING_DECREASE_SHARDS_LOAD_METRIC, WriteLoadMetric.PEAK, () -> {
            AutoShardingResult autoShardingResult = service.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(3, 1.0 / 3, 9999.0, 0.5 / 3)
            );
            assertThat(autoShardingResult.type(), is(DECREASE_SHARDS));
            assertThat(autoShardingResult.targetNumberOfShards(), is(1));
            assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
        });
    }

    public void testCalculateDecreaseShardingRecommendations_correctDecisionData() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            3,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(), // outside cooling period
                now - TimeValue.timeValueDays(4).getMillis(), // within cooling period
                now - TimeValue.timeValueDays(2).getMillis(), // within cooling period
                now - TimeValue.timeValueDays(1).getMillis(), // within cooling period
                now - 1000
            ),
            List.of(
                getWriteLoad(3, 9999.0, 0.444 / 3, 9999.0),
                getWriteLoad(3, 9999.0, 0.222 / 3, 9999.0),
                getWriteLoad(3, 9999.0, 0.333 / 3, 9999.0),
                getWriteLoad(3, 9999.0, 0.111 / 3, 9999.0)
            ),
            null
        );
        builder.put(dataStream);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")).add(DiscoveryNodeUtils.create("n2")))
            .putProjectMetadata(builder.build())
            .build();

        doWithMetricSelection(DATA_STREAMS_AUTO_SHARDING_DECREASE_SHARDS_LOAD_METRIC, WriteLoadMetric.RECENT, () -> {
            AutoShardingResult autoShardingResult = service.calculate(
                state.projectState(projectId),
                dataStream,
                createIndexStats(3, 0.9 / 3, 0.3 / 3, 1.9 / 3)
            );
            assertThat(autoShardingResult.type(), is(DECREASE_SHARDS));
            assertThat(autoShardingResult.currentNumberOfShards(), is(3));
            assertThat(autoShardingResult.targetNumberOfShards(), is(1));
            assertThat(autoShardingResult.coolDownRemaining(), is(TimeValue.ZERO));
            assertThat(decisionsLogged, hasSize(1));
            Decision decision = decisionsLogged.get(0);
            assertThat(
                decision.inputs().increaseShardsCooldown(),
                equalTo(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_INCREASE_SHARDS_COOLDOWN.getDefault(Settings.EMPTY))
            );
            assertThat(
                decision.inputs().decreaseShardsCooldown(),
                equalTo(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_DECREASE_SHARDS_COOLDOWN.getDefault(Settings.EMPTY))
            );
            assertThat(
                decision.inputs().minWriteThreads(),
                equalTo(DataStreamAutoShardingService.CLUSTER_AUTO_SHARDING_MIN_WRITE_THREADS.getDefault(Settings.EMPTY))
            );
            assertThat(
                decision.inputs().maxWriteThreads(),
                equalTo(DataStreamAutoShardingService.CLUSTER_AUTO_SHARDING_MAX_WRITE_THREADS.getDefault(Settings.EMPTY))
            );
            assertThat(decision.inputs().increaseShardsMetric(), equalTo(WriteLoadMetric.PEAK));
            assertThat(decision.inputs().decreaseShardsMetric(), equalTo(WriteLoadMetric.RECENT));
            assertThat(decision.inputs().dataStream(), equalTo(dataStreamName));
            assertThat(decision.inputs().writeIndex(), equalTo(DataStream.getDefaultBackingIndexName(dataStreamName, 5, now - 1000)));
            assertThat(decision.inputs().writeIndexAllTimeLoad(), closeTo(0.9, 1.0e-8));
            assertThat(decision.inputs().writeIndexRecentLoad(), closeTo(0.3, 1.0e-8));
            assertThat(decision.inputs().writeIndexPeakLoad(), closeTo(1.9, 1.0e-8));
            assertThat(decision.inputs().currentNumberOfWriteIndexShards(), equalTo(3));
            assertThat(decision.increaseCalculation().writeIndexLoadForIncrease(), closeTo(1.9, 1.0e-8)); // all-time
            // Increase shard count based on all-time load of 1.9 for write index:
            assertThat(decision.increaseCalculation().optimalShardCountForIncrease(), equalTo(2));
            // The highest load for decrease (i.e. recent load) within the cooling period is the 0.333 from generation 3
            assertThat(decision.decreaseCalculation().maxLoadWithinCooldown().load(), closeTo(0.333, 1.0e-8));
            assertThat(
                decision.decreaseCalculation().maxLoadWithinCooldown().previousIndexWithMaxLoad(),
                equalTo(DataStream.getDefaultBackingIndexName(dataStreamName, 3, now - TimeValue.timeValueDays(2).getMillis()))
            );
            // Decrease shard count based on recent load of 0.333 for gen 3 index
            assertThat(decision.decreaseCalculation().optimalShardCountForDecrease(), equalTo(1));
            assertThat(decision.result(), equalTo(autoShardingResult));
        });
    }

    public void testComputeOptimalNumberOfShards_zeroLoad() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 0.0), is(1));
    }

    public void testComputeOptimalNumberOfShards_smallLoad() {
        // the small values will be very common so let's randomise to make sure we never go below 1L
        double indexingLoad = randomDoubleBetween(0.0001, 1.0, true);
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, indexingLoad), is(1));
    }

    public void testComputeOptimalNumberOfShards_load2() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 2.0), is(2));
    }

    public void testComputeOptimalNumberOfShards_loadUpTo32() {
        // there's a broad range of popular values (a write index starting to be very busy, using between 3 and all of the 32 write
        // threads, so let's randomise this too to make sure we stay at 3 recommended shards)
        double indexingLoad = randomDoubleBetween(3.0002, 32.0, true);
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, indexingLoad), is(3));
    }

    public void testComputeOptimalNumberOfShards_load49() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 49.0), is(4));
    }

    public void testComputeOptimalNumberOfShards_load70() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 70.0), is(5));
    }

    public void testComputeOptimalNumberOfShards_load100() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 100.0), is(7));
    }

    public void testComputeOptimalNumberOfShards_load180() {
        assertThat(DataStreamAutoShardingService.computeOptimalNumberOfShards(MIN_WRITE_THREADS, MAX_WRITE_THREADS, 180.0), is(12));
    }

    public void testGetMaxIndexLoadWithinCoolingPeriod_withLongHistory() {
        final TimeValue coolingPeriod = TimeValue.timeValueDays(3);

        final Metadata.Builder metadataBuilder = Metadata.builder();
        final int numberOfBackingIndicesOutsideCoolingPeriod = randomIntBetween(3, 10);
        final int numberOfBackingIndicesWithinCoolingPeriod = randomIntBetween(3, 10);
        final List<Index> backingIndices = new ArrayList<>();
        final String dataStreamName = "logs";
        long now = System.currentTimeMillis();

        // to cover the entire cooling period we'll also include the backing index right before the index age calculation
        // this flag makes that index have a very low or very high write load
        boolean lastIndexBeforeCoolingPeriodHasLowWriteLoad = randomBoolean();
        for (int i = 0; i < numberOfBackingIndicesOutsideCoolingPeriod; i++) {
            long creationDate = now - (coolingPeriod.millis() * 2);
            IndexMetadata indexMetadata = createIndexMetadata(
                DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size(), creationDate),
                1,
                getWriteLoad(1, 999.0, 9999.0, 9999.0),
                creationDate
            );

            if (lastIndexBeforeCoolingPeriodHasLowWriteLoad) {
                indexMetadata = createIndexMetadata(
                    DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size(), creationDate),
                    1,
                    getWriteLoad(1, 1.0, 9999.0, 9999.0),
                    creationDate
                );
            }
            backingIndices.add(indexMetadata.getIndex());
            metadataBuilder.put(indexMetadata, false);
        }

        for (int i = 0; i < numberOfBackingIndicesWithinCoolingPeriod; i++) {
            final long createdAt = now - (coolingPeriod.getMillis() / 2);
            IndexMetadata indexMetadata;
            if (i == numberOfBackingIndicesWithinCoolingPeriod - 1) {
                indexMetadata = createIndexMetadata(
                    DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size(), createdAt),
                    3,
                    getWriteLoad(3, 5.0, 9999.0, 9999.0), // max write index within cooling period
                    createdAt
                );
            } else {
                indexMetadata = createIndexMetadata(
                    DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size(), createdAt),
                    3,
                    getWriteLoad(3, 3.0, 9999.0, 9999.0), // each backing index has a write load of 3.0
                    createdAt
                );
            }
            backingIndices.add(indexMetadata.getIndex());
            metadataBuilder.put(indexMetadata, false);
        }

        final String writeIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size());
        final IndexMetadata writeIndexMetadata = createIndexMetadata(writeIndexName, 3, null, System.currentTimeMillis());
        backingIndices.add(writeIndexMetadata.getIndex());
        metadataBuilder.put(writeIndexMetadata, false);

        final DataStream dataStream = DataStream.builder(dataStreamName, backingIndices)
            .setGeneration(backingIndices.size())
            .setMetadata(Map.of())
            .setIndexMode(IndexMode.STANDARD)
            .build();

        metadataBuilder.put(dataStream);

        Decision.DecreaseCalculation.MaxLoadWithinCooldown maxIndexLoadWithinCoolingPeriod = DataStreamAutoShardingService
            .getMaxIndexLoadWithinCoolingPeriod(
                metadataBuilder.build().getProject(),
                dataStream,
                createDecisionInputsForMaxLoadInCooldownTests(3.0, 9999.0, 9999.0, WriteLoadMetric.RECENT, WriteLoadMetric.ALL_TIME),
                () -> now
            );
        // to cover the entire cooldown period, the last index before the cooling period is taken into account
        assertThat(maxIndexLoadWithinCoolingPeriod.load(), is(lastIndexBeforeCoolingPeriodHasLowWriteLoad ? 15.0 : 999.0));
    }

    public void testGetMaxIndexLoadWithinCoolingPeriod_sumsShardLoads() {
        final TimeValue coolingPeriod = TimeValue.timeValueDays(3);

        final Metadata.Builder metadataBuilder = Metadata.builder();
        final int numberOfBackingIndicesWithinCoolingPeriod = randomIntBetween(3, 10);
        final List<Index> backingIndices = new ArrayList<>();
        final String dataStreamName = "logs";
        long now = System.currentTimeMillis();

        double expectedIsSumOfShardLoads = 0.5 + 3.0 + 0.3333;

        for (int i = 0; i < numberOfBackingIndicesWithinCoolingPeriod; i++) {
            final long createdAt = now - (coolingPeriod.getMillis() / 2);
            IndexMetadata indexMetadata;
            IndexWriteLoad.Builder builder = IndexWriteLoad.builder(3);
            for (int shardId = 0; shardId < 3; shardId++) {
                switch (shardId) {
                    case 0 -> builder.withShardWriteLoad(shardId, 0.5, 9999.0, 9999.0, 40);
                    case 1 -> builder.withShardWriteLoad(shardId, 3.0, 9999.0, 9999.0, 10);
                    case 2 -> builder.withShardWriteLoad(shardId, 0.3333, 9999.0, 9999.0, 150);
                }
            }
            indexMetadata = createIndexMetadata(
                DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size(), createdAt),
                3,
                builder.build(), // max write index within cooling period should be 0.5 (ish)
                createdAt
            );
            backingIndices.add(indexMetadata.getIndex());
            metadataBuilder.put(indexMetadata, false);
        }

        final String writeIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, backingIndices.size());
        final IndexMetadata writeIndexMetadata = createIndexMetadata(writeIndexName, 3, null, System.currentTimeMillis());
        backingIndices.add(writeIndexMetadata.getIndex());
        metadataBuilder.put(writeIndexMetadata, false);

        final DataStream dataStream = DataStream.builder(dataStreamName, backingIndices)
            .setGeneration(backingIndices.size())
            .setMetadata(Map.of())
            .setIndexMode(IndexMode.STANDARD)
            .build();

        metadataBuilder.put(dataStream);

        Decision.DecreaseCalculation.MaxLoadWithinCooldown maxIndexLoadWithinCoolingPeriod = DataStreamAutoShardingService
            .getMaxIndexLoadWithinCoolingPeriod(
                metadataBuilder.build().getProject(),
                dataStream,
                createDecisionInputsForMaxLoadInCooldownTests(0.1, 9999.0, 9999.0, WriteLoadMetric.RECENT, WriteLoadMetric.ALL_TIME),
                () -> now
            );
        assertThat(maxIndexLoadWithinCoolingPeriod.load(), is(expectedIsSumOfShardLoads));
    }

    public void testGetMaxIndexLoadWithinCoolingPeriod_usingAllTimeWriteLoad() {
        TimeValue coolingPeriod = TimeValue.timeValueDays(3);
        Metadata.Builder metadataBuilder = Metadata.builder();
        List<Index> backingIndices = new ArrayList<>();
        String dataStreamName = "logs";
        long now = System.currentTimeMillis();
        long createdAt = now - (coolingPeriod.getMillis() / 2);

        IndexMetadata indexMetadata;
        indexMetadata = createIndexMetadata(
            DataStream.getDefaultBackingIndexName(dataStreamName, 0, createdAt),
            3,
            getWriteLoad(3, 5.0, 9999.0, 9999.0),
            createdAt
        );
        backingIndices.add(indexMetadata.getIndex());
        metadataBuilder.put(indexMetadata, false);

        String writeIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        IndexMetadata writeIndexMetadata = createIndexMetadata(writeIndexName, 3, null, System.currentTimeMillis());
        backingIndices.add(writeIndexMetadata.getIndex());
        metadataBuilder.put(writeIndexMetadata, false);

        DataStream dataStream = DataStream.builder(dataStreamName, backingIndices)
            .setGeneration(2)
            .setMetadata(Map.of())
            .setIndexMode(IndexMode.STANDARD)
            .build();

        metadataBuilder.put(dataStream);

        Decision.DecreaseCalculation.MaxLoadWithinCooldown maxIndexLoadWithinCoolingPeriod = DataStreamAutoShardingService
            .getMaxIndexLoadWithinCoolingPeriod(
                metadataBuilder.build().getProject(),
                dataStream,
                createDecisionInputsForMaxLoadInCooldownTests(3.0, 9999.0, 9999.0, WriteLoadMetric.RECENT, WriteLoadMetric.ALL_TIME),
                () -> now
            );
        assertThat(maxIndexLoadWithinCoolingPeriod.load(), equalTo(3 * 5.0));
    }

    public void testGetMaxIndexLoadWithinCoolingPeriod_usingRecentWriteLoad() {
        TimeValue coolingPeriod = TimeValue.timeValueDays(3);
        Metadata.Builder metadataBuilder = Metadata.builder();
        List<Index> backingIndices = new ArrayList<>();
        String dataStreamName = "logs";
        long now = System.currentTimeMillis();
        long createdAt = now - (coolingPeriod.getMillis() / 2);

        IndexMetadata indexMetadata;
        indexMetadata = createIndexMetadata(
            DataStream.getDefaultBackingIndexName(dataStreamName, 0, createdAt),
            3,
            getWriteLoad(3, 9999.0, 5.0, 9999.0),
            createdAt
        );
        backingIndices.add(indexMetadata.getIndex());
        metadataBuilder.put(indexMetadata, false);

        String writeIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        IndexMetadata writeIndexMetadata = createIndexMetadata(writeIndexName, 3, null, System.currentTimeMillis());
        backingIndices.add(writeIndexMetadata.getIndex());
        metadataBuilder.put(writeIndexMetadata, false);

        DataStream dataStream = DataStream.builder(dataStreamName, backingIndices)
            .setGeneration(2)
            .setMetadata(Map.of())
            .setIndexMode(IndexMode.STANDARD)
            .build();

        metadataBuilder.put(dataStream);

        Decision.DecreaseCalculation.MaxLoadWithinCooldown maxIndexLoadWithinCoolingPeriod = DataStreamAutoShardingService
            .getMaxIndexLoadWithinCoolingPeriod(
                metadataBuilder.build().getProject(),
                dataStream,
                createDecisionInputsForMaxLoadInCooldownTests(9999.0, 3.0, 9999.0, WriteLoadMetric.ALL_TIME, WriteLoadMetric.RECENT),
                () -> now
            );
        assertThat(maxIndexLoadWithinCoolingPeriod.load(), equalTo(3 * 5.0));
    }

    public void testGetMaxIndexLoadWithinCoolingPeriod_usingPeakWriteLoad() {
        TimeValue coolingPeriod = TimeValue.timeValueDays(3);
        Metadata.Builder metadataBuilder = Metadata.builder();
        List<Index> backingIndices = new ArrayList<>();
        String dataStreamName = "logs";
        long now = System.currentTimeMillis();
        long createdAt = now - (coolingPeriod.getMillis() / 2);

        IndexMetadata indexMetadata;
        indexMetadata = createIndexMetadata(
            DataStream.getDefaultBackingIndexName(dataStreamName, 0, createdAt),
            3,
            getWriteLoad(3, 9999.0, 9999.0, 5.0),
            createdAt
        );
        backingIndices.add(indexMetadata.getIndex());
        metadataBuilder.put(indexMetadata, false);

        String writeIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        IndexMetadata writeIndexMetadata = createIndexMetadata(writeIndexName, 3, null, System.currentTimeMillis());
        backingIndices.add(writeIndexMetadata.getIndex());
        metadataBuilder.put(writeIndexMetadata, false);

        DataStream dataStream = DataStream.builder(dataStreamName, backingIndices)
            .setGeneration(2)
            .setMetadata(Map.of())
            .setIndexMode(IndexMode.STANDARD)
            .build();

        metadataBuilder.put(dataStream);

        Decision.DecreaseCalculation.MaxLoadWithinCooldown maxIndexLoadWithinCoolingPeriod = DataStreamAutoShardingService
            .getMaxIndexLoadWithinCoolingPeriod(
                metadataBuilder.build().getProject(),
                dataStream,
                createDecisionInputsForMaxLoadInCooldownTests(9999.0, 9999.0, 3.0, WriteLoadMetric.RECENT, WriteLoadMetric.PEAK),
                () -> now
            );
        assertThat(maxIndexLoadWithinCoolingPeriod.load(), equalTo(3 * 5.0));
    }

    private Decision.Inputs createDecisionInputsForMaxLoadInCooldownTests(
        double writeIndexAllTimeLoad,
        double writeIndexRecentLoad,
        double writeIndexPeakLoad,
        WriteLoadMetric increaseShardsMetric,
        WriteLoadMetric decreaseShardsMetric
    ) {
        return new Decision.Inputs(
            now,
            TimeValue.timeValueSeconds(270),
            TimeValue.timeValueDays(3),
            2,
            32,
            increaseShardsMetric,
            decreaseShardsMetric,
            randomProjectIdOrDefault(),
            dataStreamName,
            "the-write-index",
            writeIndexAllTimeLoad,
            writeIndexRecentLoad,
            writeIndexPeakLoad,
            3,
            1
        );
    }

    public void testAutoShardingResultValidation_increaseShardsShouldNotReportCooldown() {
        expectThrows(IllegalArgumentException.class, () -> new AutoShardingResult(INCREASE_SHARDS, 1, 3, TimeValue.timeValueSeconds(3)));
    }

    public void testAutoShardingResultValidation_decreaseShardsShouldNotReportCooldown() {
        expectThrows(IllegalArgumentException.class, () -> new AutoShardingResult(DECREASE_SHARDS, 3, 1, TimeValue.timeValueSeconds(3)));
    }

    public void testAutoShardingResultValidation_validCooldownPreventedIncrease() {
        AutoShardingResult cooldownPreventedIncrease = new AutoShardingResult(
            COOLDOWN_PREVENTED_INCREASE,
            1,
            3,
            TimeValue.timeValueSeconds(3)
        );
        assertThat(cooldownPreventedIncrease.coolDownRemaining(), is(TimeValue.timeValueSeconds(3)));
    }

    public void testAutoShardingResultValidation_validCooldownPreventedDecrease() {
        AutoShardingResult cooldownPreventedDecrease = new AutoShardingResult(
            COOLDOWN_PREVENTED_DECREASE,
            3,
            1,
            TimeValue.timeValueSeconds(7)
        );
        assertThat(cooldownPreventedDecrease.coolDownRemaining(), is(TimeValue.timeValueSeconds(7)));
    }

    private IndexStats createIndexStats(int numberOfShards, double shardWriteLoad, double shardRecentWriteLoad, double shardPeakWriteLoad) {
        String indexName = DataStream.getDefaultBackingIndexName(dataStreamName, 99); // the generation number here is not used
        Index index = new Index(indexName, randomUUID());
        IndexStats.IndexStatsBuilder builder = new IndexStats.IndexStatsBuilder(indexName, randomUUID(), null, null);
        for (int shardNumber = 0; shardNumber < numberOfShards; shardNumber++) {
            // Add stats for the primary:
            builder.add(createShardStats(shardWriteLoad, shardRecentWriteLoad, shardPeakWriteLoad, new ShardId(index, shardNumber), true));
            // Add stats for a replica, which should be ignored:
            builder.add(createShardStats(9999.0, 9999.0, 9999.0, new ShardId(index, shardNumber), false));
        }
        return builder.build();
    }

    private static ShardStats createShardStats(
        double indexingLoad,
        double recentIndexingLoad,
        double peakIndexingLoad,
        ShardId shardId,
        boolean primary
    ) {
        ShardRouting shardRouting = TestShardRouting.newShardRouting(shardId, "unused-node-id", primary, ShardRoutingState.STARTED);
        CommonStats commonStats = new CommonStats();
        commonStats.indexing = createIndexingStats(indexingLoad, recentIndexingLoad, peakIndexingLoad);
        return new ShardStats(shardRouting, commonStats, null, null, null, null, null, false, false, 0);
    }

    private static IndexingStats createIndexingStats(double indexingLoad, double recentIndexingLoad, double peakIndexingLoad) {
        int totalActiveTimeInNanos = 1_000_000_000;
        // Use the correct indexing time to give the required all-time load value of indexingLoad (aside from the rounding errors):
        long totalIndexingTimeSinceShardStartedInNanos = (long) (indexingLoad * totalActiveTimeInNanos);
        return new IndexingStats(
            new IndexingStats.Stats(
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                false,
                0,
                totalIndexingTimeSinceShardStartedInNanos,
                totalIndexingTimeSinceShardStartedInNanos,
                totalActiveTimeInNanos,
                recentIndexingLoad,
                peakIndexingLoad
            )
        );
    }

    private DataStream createDataStream(
        ProjectMetadata.Builder builder,
        String dataStreamName,
        int numberOfShards,
        Long now,
        List<Long> indicesCreationDate,
        IndexWriteLoad backingIndicesWriteLoad,
        @Nullable DataStreamAutoShardingEvent autoShardingEvent
    ) {
        return createDataStream(
            builder,
            dataStreamName,
            numberOfShards,
            now,
            indicesCreationDate,
            Stream.generate(() -> backingIndicesWriteLoad).limit(indicesCreationDate.size() - 1).toList(),
            autoShardingEvent
        );
    }

    private DataStream createDataStream(
        ProjectMetadata.Builder builder,
        String dataStreamName,
        int numberOfShards,
        Long now,
        List<Long> indicesCreationDate,
        List<IndexWriteLoad> backingIndicesWriteLoads,
        @Nullable DataStreamAutoShardingEvent autoShardingEvent
    ) {
        assert backingIndicesWriteLoads.size() == indicesCreationDate.size() - 1 : "Expected index load for all except write index";
        final List<Index> backingIndices = new ArrayList<>();
        int backingIndicesCount = indicesCreationDate.size();
        for (int k = 0; k < indicesCreationDate.size(); k++) {
            long createdAt = indicesCreationDate.get(k);
            IndexMetadata.Builder indexMetaBuilder;
            if (k < backingIndicesCount - 1) {
                IndexWriteLoad backingIndexWriteLoad = backingIndicesWriteLoads.get(k);
                indexMetaBuilder = IndexMetadata.builder(
                    createIndexMetadata(
                        DataStream.getDefaultBackingIndexName(dataStreamName, k + 1, createdAt),
                        numberOfShards,
                        backingIndexWriteLoad,
                        createdAt
                    )
                );
                // add rollover info only for non-write indices
                MaxAgeCondition rolloverCondition = new MaxAgeCondition(TimeValue.timeValueMillis(now - 2000L));
                indexMetaBuilder.putRolloverInfo(new RolloverInfo(dataStreamName, List.of(rolloverCondition), now - 2000L));
            } else {
                // write index
                indexMetaBuilder = IndexMetadata.builder(
                    createIndexMetadata(DataStream.getDefaultBackingIndexName(dataStreamName, k + 1), numberOfShards, null, createdAt)
                );
            }
            IndexMetadata indexMetadata = indexMetaBuilder.build();
            builder.put(indexMetadata, false);
            backingIndices.add(indexMetadata.getIndex());
        }
        return DataStream.builder(
            dataStreamName,
            DataStream.DataStreamIndices.backingIndicesBuilder(backingIndices).setAutoShardingEvent(autoShardingEvent).build()
        ).setGeneration(backingIndicesCount).build();
    }

    private IndexMetadata createIndexMetadata(
        String indexName,
        int numberOfShards,
        @Nullable IndexWriteLoad indexWriteLoad,
        long createdAt
    ) {
        return IndexMetadata.builder(indexName)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .build()
            )
            .stats(indexWriteLoad == null ? null : new IndexMetadataStats(indexWriteLoad, 1, 1))
            .creationDate(createdAt)
            .build();
    }

    private IndexWriteLoad getWriteLoad(int numberOfShards, double shardWriteLoad, double shardRecentWriteLoad, double shardPeakWriteLoad) {
        IndexWriteLoad.Builder builder = IndexWriteLoad.builder(numberOfShards);
        for (int shardId = 0; shardId < numberOfShards; shardId++) {
            builder.withShardWriteLoad(shardId, shardWriteLoad, shardRecentWriteLoad, shardPeakWriteLoad, 1);
        }
        return builder.build();
    }

    private void doWithMetricSelection(Setting<WriteLoadMetric> setting, WriteLoadMetric metric, Runnable action) {
        clusterSettings.applySettings(Settings.builder().put(setting.getKey(), metric).build());
        try {
            action.run();
        } finally {
            clusterSettings.applySettings(Settings.builder().put(setting.getKey(), setting.getDefault(Settings.EMPTY)).build());
        }
    }

    // Tests for PeriodicDecisionLogger

    private static class FlushedDecisionsRecorder {

        List<Decision> highestLoadIncreaseDecisions = new ArrayList<>();
        List<Decision> highestLoadNonIncreaseDecisions = new ArrayList<>();

        public void record(DataStreamAutoShardingService.PeriodicDecisionLogger.FlushedDecisions flushedDecisions) {
            highestLoadIncreaseDecisions.addAll(flushedDecisions.highestLoadIncreaseDecisions());
            highestLoadNonIncreaseDecisions.addAll(flushedDecisions.highestLoadNonIncreaseDecisions());
        }

        public void clear() {
            highestLoadIncreaseDecisions.clear();
            highestLoadNonIncreaseDecisions.clear();
        }
    }

    public void testPeriodResultLogger_logsPeriodically() {
        long start = System.currentTimeMillis();
        AtomicLong clock = new AtomicLong(start);
        FlushedDecisionsRecorder recorder = new FlushedDecisionsRecorder();
        DataStreamAutoShardingService.PeriodicDecisionLogger periodicDecisionLogger =
            new DataStreamAutoShardingService.PeriodicDecisionLogger(clock::get, recorder::record);

        // Should not flush when logging at the start time:
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(1, start));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should not flush when logging in the past:
        long pastTime = start - 1;
        clock.set(pastTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(2, pastTime));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should not flush when logging just before the interval since the start has elapsed:
        long notFlushTimeYet = start + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS - 1;
        clock.set(notFlushTimeYet);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(3, notFlushTimeYet));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should flush when logging at exactly the interval since the start has elapsed:
        long firstFlushTime = start + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS;
        clock.set(firstFlushTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(4, firstFlushTime));
        assertThat(
            recorder.highestLoadNonIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            containsInAnyOrder("data-stream-1", "data-stream-2", "data-stream-3", "data-stream-4")
        );
        recorder.clear();

        // Should not flush a second time when logging again at the same time:
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(5, firstFlushTime));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should not flush a second time when logging just before the interval since the first flush has elapsed:
        long notSecondFlushTimeYet = firstFlushTime + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS - 1;
        clock.set(notSecondFlushTimeYet);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(6, notSecondFlushTimeYet));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should flush a second time when logging some extra time after the interval since the first flush has elapsed:
        long secondFlushTime = firstFlushTime + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS + 123456L;
        clock.set(secondFlushTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(7, secondFlushTime));
        assertThat(
            recorder.highestLoadNonIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            containsInAnyOrder("data-stream-5", "data-stream-6", "data-stream-7")
        );
        recorder.clear();

        // Should not flush a third time when logging just before the interval since the second flush has elapsed:
        // (N.B. This time is more than two intervals since the start, but we count time from the last flush.)
        long thirdFlushTime = secondFlushTime + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS;
        long notThirdFlushTimeYet = thirdFlushTime - 1;
        clock.set(notThirdFlushTimeYet);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(8, notThirdFlushTimeYet));
        assertThat(recorder.highestLoadNonIncreaseDecisions, empty());

        // Should flush a third time when logging at exactly the interval since the second flush has elapsed:
        clock.set(thirdFlushTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(9, thirdFlushTime));
        assertThat(
            recorder.highestLoadNonIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            containsInAnyOrder("data-stream-8", "data-stream-9")
        );
    }

    public void testPeriodResultLogger_logsHighestLoadNonIncrementDecisions() {
        long start = System.nanoTime();
        AtomicLong clock = new AtomicLong(start);
        FlushedDecisionsRecorder recorder = new FlushedDecisionsRecorder();
        DataStreamAutoShardingService.PeriodicDecisionLogger periodicDecisionLogger =
            new DataStreamAutoShardingService.PeriodicDecisionLogger(clock::get, recorder::record);

        // Pass in 13 decisions, in the order 8, 7, 6, 5; 13, 12, 11, 10; 4, 3, 2, 1; 9. Updating the clock before the last decision.
        for (int i = 8; i >= 5; i--) {
            periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(i, start));
        }
        for (int i = 13; i >= 10; i--) {
            periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(i, start));
        }
        for (int i = 4; i >= 1; i--) {
            periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(i, start));
        }
        long flushTime = start + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS;
        clock.set(flushTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(9, flushTime));

        // Should have logged the 10 decisions with the highest load, in decreasing order, i.e. number 13 down to number 4:
        assertThat(
            recorder.highestLoadNonIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            contains(IntStream.rangeClosed(4, 13).mapToObj(i -> "data-stream-" + i).toList().reversed().toArray())
        );
    }

    public void testPeriodResultLogger_separatesIncreaseAndNonIncreaseDecisions() {
        long start = System.nanoTime();
        AtomicLong clock = new AtomicLong(start);
        FlushedDecisionsRecorder recorder = new FlushedDecisionsRecorder();
        DataStreamAutoShardingService.PeriodicDecisionLogger periodicDecisionLogger =
            new DataStreamAutoShardingService.PeriodicDecisionLogger(clock::get, recorder::record);

        // Pass in 3 decisions. Update the clock before the last decision. The highest load decision has an increment result.
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(1, start));
        periodicDecisionLogger.maybeLogDecision(createIncreaseDecision(3, start));
        long flushTime = start + DataStreamAutoShardingService.PeriodicDecisionLogger.FLUSH_INTERVAL_MILLIS;
        clock.set(flushTime);
        periodicDecisionLogger.maybeLogDecision(createNoChangeDecision(2, flushTime));

        // Assert that we correctly separated the increase and the non-increase decisions.
        assertThat(
            recorder.highestLoadIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            containsInAnyOrder("data-stream-3")
        );
        assertThat(
            recorder.highestLoadNonIncreaseDecisions.stream().map(d -> d.inputs().dataStream()).toList(),
            containsInAnyOrder("data-stream-1", "data-stream-2")
        );
    }

    /**
     * Decisions for two data streams, interleaved by load, should be grouped per data stream, with data streams ordered by their highest
     * load and each data stream's decisions ordered chronologically.
     */
    public void testPeriodResultLogger_formatDecisionsGroupsByDataStream() {
        long decisionTimestampMillis = 1795601730123L; // 2026-11-25T10:15:30.123Z
        TimeValue increaseCooldown = TimeValue.timeValueSeconds(270);
        List<Decision> sortedByLoad = List.of(
            createDecisionForFormatTests(
                decisionTimestampMillis + TimeValue.timeValueMinutes(1).millis(),
                increaseCooldown,
                "ds-a",
                ".ds-ds-a-000003",
                9.5,
                null
            ),
            createDecisionForFormatTests(decisionTimestampMillis, increaseCooldown, "ds-b", ".ds-ds-b-000001", 8.25, ".ds-ds-b-000000"),
            createDecisionForFormatTests(decisionTimestampMillis, increaseCooldown, "ds-a", ".ds-ds-a-000003", 7.25, ".ds-ds-a-000002")
        );

        assertThat(DataStreamAutoShardingService.PeriodicDecisionLogger.formatDecisions(sortedByLoad), equalTo("""

            ds-a
              - [2026-11-25T10:15:30.123Z] .ds-ds-a-000003: no change at 3 shards \
            | load all-time/recent/peak=0.100000/0.200000/7.25000 | increase: 3 shards using peak load 7.25000 \
            | decrease: 3 shards using peak load 9.10450 (.ds-ds-a-000002, min 1) | cooldown inc/dec=4.5m/3d, threads=2-32
              - [2026-11-25T10:16:30.123Z] .ds-ds-a-000003: no change at 3 shards \
            | load all-time/recent/peak=0.100000/0.200000/9.50000 | increase: 3 shards using peak load 9.50000 \
            | decrease: 3 shards using peak load 9.50000 (write index, min 1) | cooldown inc/dec=4.5m/3d, threads=2-32
            ds-b
              - [2026-11-25T10:15:30.123Z] .ds-ds-b-000001: no change at 3 shards \
            | load all-time/recent/peak=0.100000/0.200000/8.25000 | increase: 3 shards using peak load 8.25000 \
            | decrease: 3 shards using peak load 9.10450 (.ds-ds-b-000000, min 1) | cooldown inc/dec=4.5m/3d, threads=2-32"""));
    }

    /**
     * Data stream names are only unique within a project, so decisions for same-named data streams of different projects must not be
     * merged into one history. The default project is not mentioned because it is the only project of a single-project cluster.
     */
    public void testPeriodResultLogger_formatDecisionsGroupsByProjectAndDataStream() {
        long decisionTimestampMillis = 1795601730123L; // 2026-11-25T10:15:30.123Z
        TimeValue increaseCooldown = TimeValue.timeValueSeconds(270);
        ProjectId projectA = ProjectId.fromId("project-a");
        ProjectId projectB = ProjectId.fromId("project-b");
        List<Decision> sortedByLoad = List.of(
            createDecisionForFormatTests(projectA, decisionTimestampMillis, increaseCooldown, "ds", ".ds-ds-000001", 9.5, null),
            createDecisionForFormatTests(projectB, decisionTimestampMillis, increaseCooldown, "ds", ".ds-ds-000001", 8.5, null),
            createDecisionForFormatTests(ProjectId.DEFAULT, decisionTimestampMillis, increaseCooldown, "ds", ".ds-ds-000001", 7.5, null)
        );

        Map<DataStreamAutoShardingService.PeriodicDecisionLogger.DataStreamKey, List<Decision>> grouped =
            DataStreamAutoShardingService.PeriodicDecisionLogger.groupDecisions(sortedByLoad);

        assertThat(grouped.keySet().stream().map(k -> k.projectId()).toList(), contains(projectA, projectB, ProjectId.DEFAULT));
        assertThat(grouped.values().stream().map(List::size).toList(), contains(1, 1, 1));
        assertThat(
            DataStreamAutoShardingService.PeriodicDecisionLogger.formatDecisions(sortedByLoad)
                .lines()
                .filter(line -> line.startsWith("ds"))
                .toList(),
            contains("ds (project project-a)", "ds (project project-b)", "ds")
        );
    }

    /**
     * Each decision should report the settings captured when it was made, even if they changed (dynamically) within one flush interval.
     * Also covers the increase result and the skipped decrease calculation.
     */
    public void testPeriodResultLogger_formatDecisionsReportsSettingsPerDecision() {
        long decisionTimestampMillis = 1795601730123L; // 2026-11-25T10:15:30.123Z
        List<Decision> sortedByLoad = List.of(
            createDecisionForFormatTests(decisionTimestampMillis, TimeValue.timeValueSeconds(270), "ds-a", ".ds-ds-a-000001", 3.0, null),
            createDecisionForFormatTests(
                decisionTimestampMillis + TimeValue.timeValueMinutes(1).millis(),
                TimeValue.timeValueMinutes(10),
                "ds-a",
                ".ds-ds-a-000001",
                2.0,
                null
            ),
            createIncreaseDecision(1, decisionTimestampMillis)
        );

        assertThat(DataStreamAutoShardingService.PeriodicDecisionLogger.formatDecisions(sortedByLoad), equalTo("""

            ds-a
              - [2026-11-25T10:15:30.123Z] .ds-ds-a-000001: no change at 3 shards \
            | load all-time/recent/peak=0.100000/0.200000/3.00000 | increase: 3 shards using peak load 3.00000 \
            | decrease: 3 shards using peak load 3.00000 (write index, min 1) | cooldown inc/dec=4.5m/3d, threads=2-32
              - [2026-11-25T10:16:30.123Z] .ds-ds-a-000001: no change at 3 shards \
            | load all-time/recent/peak=0.100000/0.200000/2.00000 | increase: 3 shards using peak load 2.00000 \
            | decrease: 3 shards using peak load 2.00000 (write index, min 1) | cooldown inc/dec=10m/3d, threads=2-32
            data-stream-1
              - [2026-11-25T10:15:30.123Z] the-write-index: increase shards from 3 to 4 using peak load 1.00000 \
            | load all-time/recent/peak=0.100000/0.200000/1.00000 | decrease: skipped | cooldown inc/dec=4.5m/3d, threads=2-32"""));
    }

    private static Decision createDecisionForFormatTests(
        long timestampMillis,
        TimeValue increaseCooldown,
        String dataStream,
        String writeIndex,
        double peakLoad,
        @Nullable String previousIndexWithMaxLoad
    ) {
        return createDecisionForFormatTests(
            ProjectId.DEFAULT,
            timestampMillis,
            increaseCooldown,
            dataStream,
            writeIndex,
            peakLoad,
            previousIndexWithMaxLoad
        );
    }

    private static Decision createDecisionForFormatTests(
        ProjectId projectId,
        long timestampMillis,
        TimeValue increaseCooldown,
        String dataStream,
        String writeIndex,
        double peakLoad,
        @Nullable String previousIndexWithMaxLoad
    ) {
        Decision.Inputs inputs = new Decision.Inputs(
            timestampMillis,
            increaseCooldown,
            TimeValue.timeValueDays(3),
            2,
            32,
            WriteLoadMetric.PEAK,
            WriteLoadMetric.PEAK,
            projectId,
            dataStream,
            writeIndex,
            0.1,
            0.2,
            peakLoad,
            3,
            1
        );
        double maxLoadForDecrease = previousIndexWithMaxLoad == null ? peakLoad : 9.1045;
        return new Decision(
            inputs,
            new Decision.IncreaseCalculation(peakLoad, 3, null),
            new Decision.DecreaseCalculation(
                new Decision.DecreaseCalculation.MaxLoadWithinCooldown(maxLoadForDecrease, previousIndexWithMaxLoad),
                3,
                null
            ),
            new AutoShardingResult(AutoShardingType.NO_CHANGE_REQUIRED, 3, 3, TimeValue.ZERO)
        );
    }

    private DataStreamAutoShardingService.Decision createNoChangeDecision(int writeIndexLoad, long decisionTimestamp) {
        return new Decision(
            createDecisionInputsForPeriodLoggerTests(writeIndexLoad, decisionTimestamp),
            new Decision.IncreaseCalculation(1.0 * writeIndexLoad, 2, null),
            null,
            new AutoShardingResult(AutoShardingType.NO_CHANGE_REQUIRED, 3, 3, TimeValue.ZERO)
        );
    }

    private DataStreamAutoShardingService.Decision createIncreaseDecision(int writeIndexLoad, long decisionTimestamp) {
        AutoShardingResult result = new AutoShardingResult(INCREASE_SHARDS, 3, 4, TimeValue.ZERO);
        return new Decision(
            createDecisionInputsForPeriodLoggerTests(writeIndexLoad, decisionTimestamp),
            new Decision.IncreaseCalculation(1.0 * writeIndexLoad, 4, result),
            null,
            result
        );
    }

    private static Decision.Inputs createDecisionInputsForPeriodLoggerTests(
        int writeIndexLoadForIncreaseAndDataStreamName,
        long decisionTimestamp
    ) {
        return new Decision.Inputs(
            decisionTimestamp,
            TimeValue.timeValueSeconds(270),
            TimeValue.timeValueDays(3),
            2,
            32,
            WriteLoadMetric.PEAK,
            WriteLoadMetric.ALL_TIME,
            ProjectId.DEFAULT,
            "data-stream-" + writeIndexLoadForIncreaseAndDataStreamName,
            "the-write-index",
            0.1,
            0.2,
            1.0 * writeIndexLoadForIncreaseAndDataStreamName,
            3,
            1
        );
    }

    public void testCalculateReturnsNotApplicableForLookupIndexMode() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createLookupModeDataStream(builder);
        ClusterState state = createClusterStateWithDataStream(builder);

        AutoShardingResult autoShardingResult = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 1.0, 1.0, 1.0)
        );
        assertThat(autoShardingResult, is(NOT_APPLICABLE_RESULT));
        assertThat(decisionsLogged, hasSize(0));
    }

    public void testCalculateReturnsNotApplicableForLookupIndexModeWithNullStats() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createLookupModeDataStream(builder);
        ClusterState state = createClusterStateWithDataStream(builder);

        AutoShardingResult autoShardingResult = service.calculate(state.projectState(projectId), dataStream, null);
        assertThat(autoShardingResult, is(NOT_APPLICABLE_RESULT));
        assertThat(decisionsLogged, hasSize(0));
    }

    /**
     * Regression test for https://github.com/elastic/elasticsearch/issues/134505.
     * When a data stream's stored indexMode is stale (null) but the matching composable template declares
     * {@code index.mode: lookup}, auto-sharding must return NOT_APPLICABLE rather than recommending a shard
     * increase that would then cause rollover to fail.
     */
    public void testCalculateReturnsNotApplicableWhenTemplateHasLookupIndexMode() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);

        // Build the data stream with a null (stale) indexMode.
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 3000, now - 2000, now - 1000),
            getWriteLoad(1, 2.0, 2.0, 2.0),
            null
        );
        assert dataStream.getIndexMode() == null : "test assumes null (stale) indexMode on the data stream";

        // Register a composable template matching the data stream's name that declares lookup mode.
        var lookupTemplate = new Template(Settings.builder().put("index.mode", "lookup").build(), null, null);
        var composableTemplate = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(dataStreamName + "*"))
            .template(lookupTemplate)
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
        builder.put(dataStreamName + "_template", composableTemplate);

        ClusterState state = createClusterStateWithDataStream(builder);

        // With real stats: should be NOT_APPLICABLE because the effective mode is LOOKUP.
        AutoShardingResult withStats = service.calculate(state.projectState(projectId), dataStream, createIndexStats(1, 1.0, 1.0, 1.0));
        assertThat(withStats, is(NOT_APPLICABLE_RESULT));
        assertThat(decisionsLogged, hasSize(0));

        // With null stats: same guard should fire before the null-stats check.
        AutoShardingResult withNullStats = service.calculate(state.projectState(projectId), dataStream, null);
        assertThat(withNullStats, is(NOT_APPLICABLE_RESULT));
        assertThat(decisionsLogged, hasSize(0));
    }

    /**
     * Ensures that the template-fallback logic in {@link DataStreamAutoShardingService} does not interfere when the
     * matching template has no index mode set (the common, non-LOOKUP case).
     */
    public void testCalculateProducesNormalResultWhenTemplateHasNoIndexMode() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);

        // Build a data stream whose write index has a high load, so auto-sharding would recommend an increase.
        DataStream dataStream = createDataStream(
            builder,
            dataStreamName,
            1,
            now,
            List.of(now - 3000, now - 2000, now - 1000),
            getWriteLoad(1, 2.0, 2.0, 2.0),
            null
        );

        // Template present but with no index.mode setting — should not trigger the LOOKUP guard.
        var composableTemplate = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(dataStreamName + "*"))
            .template(new Template(null, null, null))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .build();
        builder.put(dataStreamName + "_template", composableTemplate);

        ClusterState state = createClusterStateWithDataStream(builder);

        AutoShardingResult result = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 9999.0, 9999.0, 9999.0)
        );
        assertThat(result.type(), is(INCREASE_SHARDS));
    }

    public void testCalculateDecreaseShardingRecommendations_respectsMinNumberOfShards() {
        // a 3-shard data stream, old enough to be reduced, whose load calls for 1 shard
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createOldLowLoadDataStream(builder, dataStreamName, 3);
        builder.put(dataStream);
        ClusterState state = createClusterStateWithDataStream(builder);
        IndexStats writeIndexStats = createIndexStats(3, 9999.0, 9999.0, 1.0 / 3);

        // with the default minimum of 1 the load alone dictates the target
        AutoShardingResult result = service.calculate(state.projectState(projectId), dataStream, writeIndexStats);
        assertThat(result.type(), is(DECREASE_SHARDS));
        assertThat(result.targetNumberOfShards(), is(1));

        // a minimum below the current shard count caps the decrease
        clusterSettings.applySettings(
            Settings.builder().put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_MIN_NUMBER_OF_SHARDS.getKey(), 2).build()
        );
        result = service.calculate(state.projectState(projectId), dataStream, writeIndexStats);
        assertThat(result.type(), is(DECREASE_SHARDS));
        assertThat(result.targetNumberOfShards(), is(2));
        assertThat(decisionsLogged.getLast().inputs().minNumberOfShards(), is(2));

        // a minimum equal to the current shard count prevents the decrease
        clusterSettings.applySettings(
            Settings.builder().put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_MIN_NUMBER_OF_SHARDS.getKey(), 3).build()
        );
        result = service.calculate(state.projectState(projectId), dataStream, writeIndexStats);
        assertThat(result.type(), is(NO_CHANGE_REQUIRED));
        assertThat(result.targetNumberOfShards(), is(3));

        // a minimum above the current shard count does not force an increase
        clusterSettings.applySettings(
            Settings.builder().put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_MIN_NUMBER_OF_SHARDS.getKey(), 5).build()
        );
        result = service.calculate(state.projectState(projectId), dataStream, writeIndexStats);
        assertThat(result.type(), is(NO_CHANGE_REQUIRED));
        assertThat(result.targetNumberOfShards(), is(3));
    }

    public void testCalculateDecreaseShardingRecommendations_timeSeriesMinNumberOfShards() {
        // two 3-shard data streams with identical low load: one time series, one standard
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream timeSeriesDataStream = createOldLowLoadDataStream(builder, dataStreamName, 3).copy()
            .setIndexMode(IndexMode.TIME_SERIES)
            .build();
        builder.put(timeSeriesDataStream);
        String standardDataStreamName = dataStreamName + "-standard";
        DataStream standardDataStream = createOldLowLoadDataStream(builder, standardDataStreamName, 3);
        builder.put(standardDataStream);
        ClusterState state = createClusterStateWithDataStream(builder);
        IndexStats writeIndexStats = createIndexStats(3, 9999.0, 9999.0, 1.0 / 3);

        // the time series minimum only applies to time series data streams
        clusterSettings.applySettings(
            Settings.builder()
                .put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_TIME_SERIES_MIN_NUMBER_OF_SHARDS.getKey(), 3)
                .build()
        );
        AutoShardingResult timeSeriesResult = service.calculate(state.projectState(projectId), timeSeriesDataStream, writeIndexStats);
        assertThat(timeSeriesResult.type(), is(NO_CHANGE_REQUIRED));
        assertThat(timeSeriesResult.targetNumberOfShards(), is(3));
        AutoShardingResult standardResult = service.calculate(state.projectState(projectId), standardDataStream, writeIndexStats);
        assertThat(standardResult.type(), is(DECREASE_SHARDS));
        assertThat(standardResult.targetNumberOfShards(), is(1));
    }

    /**
     * The index mode used to pick the minimum is the one the next backing index will get, i.e. the one from the matching template, so a
     * data stream with a stale (null) index mode still gets the time series minimum when its template declares time series mode.
     */
    public void testCalculateDecreaseShardingRecommendations_timeSeriesMinNumberOfShardsResolvedFromTemplate() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createOldLowLoadDataStream(builder, dataStreamName, 3);
        assert dataStream.getIndexMode() == null : "test assumes null (stale) indexMode on the data stream";
        builder.put(dataStream);
        var timeSeriesTemplate = new Template(Settings.builder().put("index.mode", "time_series").build(), null, null);
        builder.put(
            dataStreamName + "_template",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(dataStreamName + "*"))
                .template(timeSeriesTemplate)
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .build()
        );
        ClusterState state = createClusterStateWithDataStream(builder);
        clusterSettings.applySettings(
            Settings.builder()
                .put(DataStreamAutoShardingService.DATA_STREAMS_AUTO_SHARDING_TIME_SERIES_MIN_NUMBER_OF_SHARDS.getKey(), 3)
                .build()
        );

        AutoShardingResult result = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(3, 9999.0, 9999.0, 1.0 / 3)
        );
        assertThat(result.type(), is(NO_CHANGE_REQUIRED));
        assertThat(result.targetNumberOfShards(), is(3));
        assertThat(decisionsLogged.getLast().inputs().minNumberOfShards(), is(3));
    }

    /**
     * An unmanaged system data stream ignores a broader template with a higher priority, so the {@code lookup} mode of that template
     * doesn't switch auto-sharding off.
     */
    public void testCalculateIgnoresBroaderTemplateOfUnmanagedSystemDataStream() {
        var projectId = randomProjectIdOrDefault();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(projectId);
        DataStream dataStream = createDataStream(
            builder,
            UNMANAGED_SYSTEM_DATA_STREAM,
            1,
            now,
            List.of(now - 3000, now - 2000, now - 1000),
            getWriteLoad(1, 2.0, 2.0, 2.0),
            null
        ).copy().setSystem(true).setHidden(true).build();
        builder.put(
            "broader",
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(".test-*"))
                .priority(10L)
                .template(new Template(Settings.builder().put("index.mode", "lookup").build(), null, null))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .build()
        );
        ClusterState state = createClusterStateWithDataStream(builder);

        AutoShardingResult result = service.calculate(
            state.projectState(projectId),
            dataStream,
            createIndexStats(1, 9999.0, 9999.0, 9999.0)
        );
        assertThat(result.type(), is(INCREASE_SHARDS));
    }

    private static SystemIndices unmanagedSystemDataStreamIndices() {
        SystemDataStreamDescriptor descriptor = new SystemDataStreamDescriptor(
            UNMANAGED_SYSTEM_DATA_STREAM,
            "unmanaged system data stream",
            SystemDataStreamDescriptor.Type.EXTERNAL_UNMANAGED,
            null,
            Map.of(),
            List.of("test"),
            "test",
            null
        );
        return new SystemIndices(List.of(new SystemIndices.Feature("test", "test feature", List.of(), List.of(descriptor))));
    }

    /**
     * Creates a data stream with 5 backing indices of {@code numberOfShards} shards, old enough for the decrease cooldown to have lapsed,
     * whose previous backing indices each carried a peak load of about 1 across all their shards (i.e. enough for a single shard).
     */
    private DataStream createOldLowLoadDataStream(ProjectMetadata.Builder builder, String name, int numberOfShards) {
        return createDataStream(
            builder,
            name,
            numberOfShards,
            now,
            List.of(
                now - TimeValue.timeValueDays(21).getMillis(),
                now - TimeValue.timeValueDays(15).getMillis(),
                now - TimeValue.timeValueDays(4).getMillis(),
                now - TimeValue.timeValueDays(2).getMillis(),
                now - 1000
            ),
            getWriteLoad(numberOfShards, 9999.0, 9999.0, 1.0 / numberOfShards),
            null
        );
    }

    private DataStream createLookupModeDataStream(ProjectMetadata.Builder builder) {
        DataStream dataStream = DataStream.builder(dataStreamName, List.of(new Index("test-index", randomUUID())))
            .setGeneration(1)
            .setIndexMode(IndexMode.LOOKUP)
            .build();
        builder.put(dataStream);
        return dataStream;
    }

    private ClusterState createClusterStateWithDataStream(ProjectMetadata.Builder builder) {
        return ClusterState.builder(ClusterName.DEFAULT)
            .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("n1")))
            .putProjectMetadata(builder.build())
            .build();
    }
}
