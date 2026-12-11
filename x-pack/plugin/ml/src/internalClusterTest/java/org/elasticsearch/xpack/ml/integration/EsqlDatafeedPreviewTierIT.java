/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.ml.action.PreviewDatafeedAction;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.core.plugin.EsqlCorePlugin;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.NodeRoles.onlyRoles;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Runs {@link PreviewDatafeedAction} on an ES|QL datafeed over indices on different data tiers. Preview excludes the cold and frozen
 * tiers only when the request has no start and no end, as DSL preview does. This shows that ES|QL honours a {@code _tier} condition in
 * its request filter, and that the preview action passes the filter on to the ES|QL extractor, including through auto-chunking.
 * <p>
 * A frozen index cannot be created outside a partial searchable snapshot, so the cold index stands in for the frozen tier.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlDatafeedPreviewTierIT extends BaseMlIntegTestCase {

    private static final String HOT_INDEX = "esql-tier-hot";
    private static final String COLD_INDEX = "esql-tier-cold";
    private static final String NO_TIER_INDEX = "esql-tier-none";

    /** The shards of every ES|QL compute request since the cluster started, as {@code [index][shard]} ids. */
    private final Set<String> scannedShards = ConcurrentCollections.newConcurrentSet();

    /** The ES|QL compute requests whose description did not have the expected shape, so their shards are not in scannedShards. */
    private final AtomicInteger unreadableRequests = new AtomicInteger();

    @BeforeClass
    public static void checkFeatureFlagEnabled() {
        assumeTrue("ES|QL datafeeds feature flag must be enabled", MachineLearning.ESQL_DATAFEEDS_FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings)).put("esql.federation.enabled", false).build();
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            EsqlCorePlugin.class,
            EncryptionPlugin.class,
            EsqlPlugin.class,
            MockTransportService.TestPlugin.class
        );
    }

    public void testPreviewWithoutTimeBoundsShouldExcludeColdRows() throws Exception {
        setUpCluster();

        String preview = preview(null, null);

        assertThat(preview, containsString("hot-doc"));
        assertThat(preview, containsString("no-tier-doc"));
        assertThat(preview, not(containsString("cold-doc")));
        // The rows alone cannot show it: the auto-chunking summary probe is a separate query that could still scan the cold index.
        assertThat(scannedShards(), not(containsString(shardOf(COLD_INDEX))));
        assertThat(scannedShards(), allOf(containsString(shardOf(HOT_INDEX)), containsString(shardOf(NO_TIER_INDEX))));
    }

    public void testPreviewWithTimeBoundsShouldReadEveryTier() throws Exception {
        setUpCluster();

        String preview = preview(0L, 10_000L);

        assertThat(preview, containsString("hot-doc"));
        assertThat(preview, containsString("no-tier-doc"));
        assertThat(preview, containsString("cold-doc"));
        // Shows that the capture sees the cold index when nothing excludes it.
        assertThat(
            scannedShards(),
            allOf(containsString(shardOf(HOT_INDEX)), containsString(shardOf(COLD_INDEX)), containsString(shardOf(NO_TIER_INDEX)))
        );
    }

    /** The shards ES|QL scanned, after checking that every compute request could be read, the summary probe's included. */
    private String scannedShards() {
        assertThat("compute requests with an unreadable description", unreadableRequests.get(), equalTo(0));
        return String.join(" ", scannedShards);
    }

    private static String shardOf(String index) {
        return "[" + index + "][0]";
    }

    private void setUpCluster() throws Exception {
        internalCluster().ensureAtMostNumDataNodes(0);
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(onlyRoles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE)));
        ensureStableCluster(2);
        createIndex(HOT_INDEX, DataTier.DATA_HOT, "hot-doc");
        createIndex(COLD_INDEX, DataTier.DATA_COLD, "cold-doc");
        createIndex(NO_TIER_INDEX, null, "no-tier-doc");
        // A new index defaults to data_content; clearing the preference leaves it without a tier, as on serverless.
        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(NO_TIER_INDEX)
                .setSettings(Settings.builder().putNull(DataTier.TIER_PREFERENCE))
        );
        assertThat(
            client().admin()
                .indices()
                .prepareGetSettings(TEST_REQUEST_TIMEOUT, NO_TIER_INDEX)
                .get()
                .getSetting(NO_TIER_INDEX, DataTier.TIER_PREFERENCE),
            emptyOrNullString()
        );
        refresh(HOT_INDEX, COLD_INDEX, NO_TIER_INDEX);
        for (TransportService transportService : internalCluster().getInstances(TransportService.class)) {
            MockTransportService.getInstance(transportService.getLocalNode().getName())
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    // DataNodeRequest#shards is package-private, so read the shards from the task description, which starts with them.
                    // Never throw here: a description that cannot be read is counted, and the tests fail on the count afterwards.
                    String description = request.getDescription();
                    int planStart = description.indexOf(" plan=");
                    if (planStart < 0) {
                        unreadableRequests.incrementAndGet();
                    } else {
                        scannedShards.add(description.substring(0, planStart));
                    }
                    handler.messageReceived(request, channel, task);
                });
        }
    }

    private void createIndex(String index, String tierPreference, String source) {
        Settings.Builder settings = Settings.builder().put(indexSettings(1, 0).build());
        if (tierPreference != null) {
            settings.put(DataTier.TIER_PREFERENCE, tierPreference);
        }
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(settings)
                .setMapping("@timestamp", "type=date,format=epoch_millis", "source", "type=keyword")
        );
        ensureGreen(index);
        prepareIndex(index).setSource("@timestamp", 1_500L, "source", source).get();
    }

    private String preview(Long start, Long end) {
        Job.Builder job = new Job.Builder("esql-preview-tier-job");
        job.setAnalysisConfig(
            new AnalysisConfig.Builder(Collections.singletonList(new Detector.Builder("count", null).setByFieldName("source").build()))
                .setBucketSpan(TimeValue.timeValueDays(1))
        );
        job.setDataDescription(new DataDescription.Builder().setTimeField("@timestamp").setTimeFormat(DataDescription.EPOCH_MS));
        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-preview-tier-datafeed", "esql-preview-tier-job").setEsqlQuery(
            "FROM esql-tier-* | KEEP @timestamp, source"
        ).setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig()).build();

        return Strings.toString(
            client().execute(PreviewDatafeedAction.INSTANCE, new PreviewDatafeedAction.Request(datafeed, job, start, end)).actionGet()
        );
    }
}
