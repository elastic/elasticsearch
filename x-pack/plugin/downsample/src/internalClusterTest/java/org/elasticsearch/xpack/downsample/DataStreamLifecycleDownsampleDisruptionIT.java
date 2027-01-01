/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.action.admin.indices.flush.FlushAction;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.datastreams.lifecycle.PutDataStreamLifecycleAction;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.cluster.metadata.DataStreamLifecycle;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.allocation.decider.EnableAllocationDecider;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.lifecycle.DataStreamLifecycleService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.junit.After;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class DataStreamLifecycleDownsampleDisruptionIT extends DownsamplingIntegTestCase {
    private static final Logger logger = LogManager.getLogger(DataStreamLifecycleDownsampleDisruptionIT.class);
    public static final int DOC_COUNT = 25_000;
    private static final String DATA_STREAM = "metrics-foo";
    private static final int DATA_NODES = 3;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(DownsampleDisruptionPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(DataStreamLifecycleService.DATA_STREAM_LIFECYCLE_POLL_INTERVAL, "1s")
            // We disable shard rebalancing to avoid shard relocations timing out the `ensureGreen` call at the end of the test. See #131394
            .put(EnableAllocationDecider.CLUSTER_ROUTING_REBALANCE_ENABLE_SETTING.getKey(), "none")
            // TODO: under node restarts the coordinator can release a shard's batch while the primary still reads it ("batch already
            // closed"). The downsample target index takes the TSDB batch default, so batch indexing is turned off cluster-wide.
            // Randomize batch indexing here once https://github.com/elastic/elasticsearch/pull/164377 is merged.
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false)
            .build();
    }

    @After
    public void resetDisruptionPlugin() {
        DownsampleDisruptionPlugin.reset();
    }

    /**
     * Restarts every node, one at a time, while the shard-level downsample tasks are running.
     */
    public void testDataStreamLifecycleDownsampleRollingRestart() throws Exception {
        startCluster(1);
        final int shards = between(1, 3);
        final DownsampleConfig config = new DownsampleConfig(new DateHistogramInterval("5m"), randomSamplingMethod());
        final String sourceIndex = setupAndLoadDataStream(shards, between(0, 1), config);
        final String targetIndex = "downsample-5m-" + sourceIndex;

        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(sourceIndex, targetIndex));
        rollover();
        logger.info("-> Waiting for the data stream lifecycle to start the downsampling operation before starting the disruption.");
        awaitParked(shards);

        // Now that the source is read-only, we can also create the reference index
        String referenceIndex = "reference-index";
        DownsampleDisruptionPlugin.stopParking();
        downsampleReference(sourceIndex, config, referenceIndex);
        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(sourceIndex, targetIndex));

        logger.info("-> restarting all nodes while the shard downsample tasks are running");
        internalCluster().rollingRestart(new InternalTestCluster.RestartCallback());
        ensureStableCluster(internalCluster().size());
        DownsampleDisruptionPlugin.release();
        assertDataStreamDownsampled(sourceIndex, targetIndex, referenceIndex);
    }

    /**
     * Fails over the master while the downsample operation the data stream lifecycle started is in progress. The data stream
     * lifecycle of the new master has to pick up the operation and replace the source index once it completes.
     */
    public void testDataStreamLifecycleDownsampleMasterFailover() throws Exception {
        startCluster(3);
        final int shards = between(1, 3);
        final DownsampleConfig config = new DownsampleConfig(new DateHistogramInterval("5m"), randomSamplingMethod());
        final String sourceIndex = setupAndLoadDataStream(shards, between(0, 1), config);
        final String targetIndex = "downsample-5m-" + sourceIndex;
        final String referenceIndex = "reference-index";

        final MasterFailoverPoint failoverPoint = randomFrom(MasterFailoverPoint.values());
        logger.info("-> failing over the master at [{}]", failoverPoint);
        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(sourceIndex, targetIndex));
        rollover();
        awaitParked(shards);
        // The reference has to be produced while the source index still exists, so the shard-level tasks are parked first
        DownsampleDisruptionPlugin.stopParking();
        downsampleReference(sourceIndex, config, referenceIndex);
        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(sourceIndex, targetIndex));
        if (failoverPoint == MasterFailoverPoint.REFRESH_TARGET || failoverPoint == MasterFailoverPoint.FLUSH_TARGET) {
            final String action = failoverPoint == MasterFailoverPoint.REFRESH_TARGET ? RefreshAction.NAME : FlushAction.NAME;
            DownsampleDisruptionPlugin.park(1, DownsampleDisruptionPlugin.actionOnIndex(action, targetIndex));
            DownsampleDisruptionPlugin.releaseParked();
            awaitParked(1);
        }

        final String master = internalCluster().getMasterName();
        if (randomBoolean()) {
            logger.info("-> stopping master node [{}]", master);
            internalCluster().stopCurrentMasterNode();
        } else {
            logger.info("-> restarting master node [{}]", master);
            internalCluster().restartNode(master);
        }
        ensureStableCluster(internalCluster().size());

        DownsampleDisruptionPlugin.release();
        assertDataStreamDownsampled(sourceIndex, targetIndex, referenceIndex);
    }

    /**
     * Configures two downsampling rounds and restarts a node that runs a shard-level task of the second round, which downsamples
     * the downsample index of the first round.
     */
    public void testDataStreamLifecycleMultiRoundDownsampleNodeRestart() throws Exception {
        startCluster(1);
        final int shards = between(1, 3);
        final DownsampleConfig.SamplingMethod samplingMethod = randomSamplingMethod();
        final DownsampleConfig firstRound = new DownsampleConfig(new DateHistogramInterval("5m"), samplingMethod);
        final DownsampleConfig config = new DownsampleConfig(new DateHistogramInterval("10m"), samplingMethod);
        final String sourceIndex = setupAndLoadDataStream(shards, between(0, 1), firstRound);
        final String firstRoundIndex = "downsample-5m-" + sourceIndex;
        final String secondRoundIndex = "downsample-10m-" + sourceIndex;

        // The second round downsamples the first round's index, so this parks only the second round
        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(firstRoundIndex, secondRoundIndex));
        rollover();
        logger.info("-> waiting for the first round to replace [{}] with [{}]", sourceIndex, firstRoundIndex);
        assertBusy(() -> {
            assertThat(getDataStreamBackingIndexNames(DATA_STREAM).get(0), equalTo(firstRoundIndex));
            assertFalse(indexExists(sourceIndex));
        }, 2, TimeUnit.MINUTES);

        logger.info("-> adding the second round to the lifecycle");
        final DataStreamLifecycle twoRounds = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(samplingMethod)
            .downsamplingRounds(
                List.of(
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), firstRound.getFixedInterval()),
                    new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueSeconds(10), config.getFixedInterval())
                )
            )
            .build();
        assertAcked(
            client().execute(
                PutDataStreamLifecycleAction.INSTANCE,
                new PutDataStreamLifecycleAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new String[] { DATA_STREAM },
                    twoRounds
                )
            )
        );
        awaitParked(shards);
        String referenceIndex = "reference-index";
        DownsampleDisruptionPlugin.stopParking();
        downsampleReference(firstRoundIndex, config, referenceIndex);
        DownsampleDisruptionPlugin.parkAll(DownsampleDisruptionPlugin.downsamplingShardTaskInto(firstRoundIndex, secondRoundIndex));

        final String victim = randomFrom(DownsampleDisruptionPlugin.parkedOnNodes());
        logger.info("-> restarting node [{}] running a shard downsample task of the second round", victim);
        internalCluster().restartNode(victim);
        ensureStableCluster(internalCluster().size());
        awaitParked(shards);

        DownsampleDisruptionPlugin.release();
        assertDataStreamDownsampled(firstRoundIndex, secondRoundIndex, referenceIndex);
    }

    private void startCluster(int masterNodes) {
        internalCluster().startMasterOnlyNodes(masterNodes);
        internalCluster().startDataOnlyNodes(DATA_NODES);
        ensureStableCluster(masterNodes + DATA_NODES);
        ensureGreen();
    }

    /**
     * Creates the data stream with a lifecycle that downsamples with {@code config} right after rollover and ingests the
     * documents into its first backing index.
     *
     * @return the name of the first backing index, the one the data stream lifecycle downsamples after {@link #rollover()}
     */
    private String setupAndLoadDataStream(int shards, int replicas, DownsampleConfig config) throws Exception {
        final List<DataStreamLifecycle.DownsamplingRound> rounds = List.of(
            new DataStreamLifecycle.DownsamplingRound(TimeValue.timeValueMillis(0), config.getFixedInterval())
        );
        final DataStreamLifecycle.Template lifecycle = DataStreamLifecycle.dataLifecycleBuilder()
            .downsamplingMethod(config.getSamplingMethod())
            .downsamplingRounds(rounds)
            .buildTemplate();
        logger.info("-> creating data stream with [{}] shards and [{}] replicas, downsampling rounds {}", shards, replicas, rounds);
        putTSDBIndexTemplate(DATA_STREAM + "*", "1986-01-08T23:40:53.384Z", "2022-01-08T23:40:53.384Z", lifecycle, shards, replicas);
        indexDocuments(DATA_STREAM, DOC_COUNT, "1990-09-09T18:00:00");
        // Remove the start/end time boundaries before the rollover, they're there just to ease testing, so the data stream
        // lifecycle doesn't have to wait for the end_time to lapse
        putTSDBIndexTemplate(DATA_STREAM + "*", null, null, lifecycle, shards, replicas);
        ensureGreen(DATA_STREAM);
        return getDataStreamBackingIndexNames(DATA_STREAM).get(0);
    }

    private void rollover() {
        safeGet(client().execute(RolloverAction.INSTANCE, new RolloverRequest(DATA_STREAM, null)));
    }

    /**
     * Downsamples {@code sourceIndex}, which the data stream lifecycle made read-only, into the reference index.
     */
    private void downsampleReference(String sourceIndex, DownsampleConfig config, String referenceIndex) {
        logger.info("-> downsampling [{}] into the reference index with [{}]", sourceIndex, config);
        assertAcked(
            client().execute(
                DownsampleAction.INSTANCE,
                new DownsampleAction.Request(TEST_REQUEST_TIMEOUT, sourceIndex, referenceIndex, TimeValue.timeValueMinutes(1), config)
            )
        );
    }

    /**
     * Waits until the data stream lifecycle replaced {@code replacedIndex} with {@code downsampleIndex} and deleted it, and asserts
     * that the downsample index is complete and identical to the reference.
     */
    private void assertDataStreamDownsampled(String replacedIndex, String downsampleIndex, String referenceIndex) throws Exception {
        logger.info("-> waiting for [{}] to replace [{}] in the data stream", downsampleIndex, replacedIndex);
        assertBusy(() -> {
            final List<String> backingIndices = getDataStreamBackingIndexNames(DATA_STREAM);
            assertThat(backingIndices, hasSize(2));
            assertThat(backingIndices.get(0), equalTo(downsampleIndex));
            assertFalse(indexExists(replacedIndex));
        }, 2, TimeUnit.MINUTES);

        final IndexMetadata metadata = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT)
            .get()
            .getState()
            .metadata()
            .getProject()
            .index(downsampleIndex);
        assertThat(IndexMetadata.INDEX_DOWNSAMPLE_STATUS.get(metadata.getSettings()), equalTo(IndexMetadata.DownsampleTaskStatus.SUCCESS));
        ensureGreen(downsampleIndex);
        assertSameDocuments(referenceIndex, downsampleIndex);
    }

    private enum MasterFailoverPoint {
        /** The shard-level downsample tasks are running. */
        SHARD_TASKS,
        /** All shard-level tasks completed, the downsample index is being refreshed before it is marked as successfully downsampled. */
        REFRESH_TARGET,
        /**
         * The downsample index is marked as successfully downsampled, the downsample request has not completed. The data stream
         * lifecycle does not wait for the request to complete, it replaces the source index in its next run once it sees the status,
         * so the failover happens right before or right after the replacement.
         */
        FLUSH_TARGET
    }
}
