/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.cluster.routing.allocation.mapper.DataTierFieldMapper;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedTimingStats;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.core.plugin.EsqlCorePlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractorFactory;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.BeforeClass;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Set;

import static org.elasticsearch.test.NodeRoles.onlyRoles;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Runs a real ES|QL query through {@link EsqlDataExtractorFactory} with the tier exclusion that datafeed preview passes as its extra
 * filter. The unit tests only see the {@code QueryBuilder} handed to a stub; this test shows that ES|QL honours a {@code _tier}
 * condition in its request filter, and that an index without a tier preference is kept, which is the situation on serverless.
 * A frozen index cannot be created outside a partial searchable snapshot, so the cold index stands in for the frozen tier.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlDatafeedExtraFilterIT extends BaseMlIntegTestCase {

    private static final String HOT_INDEX = "esql-tier-hot";
    private static final String COLD_INDEX = "esql-tier-cold";
    private static final String UNTIERED_INDEX = "esql-tier-none";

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
            EsqlPlugin.class
        );
    }

    public void testTierExclusionShouldDropColdRowsOnly() throws Exception {
        setUpCluster();

        String data = extract(tierExclusion());

        assertThat(data, containsString("hot-doc"));
        assertThat(data, containsString("untiered-doc"));
        assertThat(data, not(containsString("cold-doc")));
    }

    public void testNoExtraFilterShouldReadEveryTier() throws Exception {
        setUpCluster();

        String data = extract(null);

        assertThat(data, containsString("hot-doc"));
        assertThat(data, containsString("untiered-doc"));
        assertThat(data, containsString("cold-doc"));
    }

    /** The filter {@code TransportPreviewDatafeedAction} passes when the request has no start and no end. */
    private static QueryBuilder tierExclusion() {
        return QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery(DataTierFieldMapper.NAME, "data_frozen", "data_cold"));
    }

    private void setUpCluster() throws Exception {
        internalCluster().ensureAtMostNumDataNodes(0);
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(onlyRoles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE)));
        ensureStableCluster(2);
        createIndex(HOT_INDEX, DataTier.DATA_HOT, "hot-doc");
        createIndex(COLD_INDEX, DataTier.DATA_COLD, "cold-doc");
        createIndex(UNTIERED_INDEX, null, "untiered-doc");
        refresh(HOT_INDEX, COLD_INDEX, UNTIERED_INDEX);
    }

    private void createIndex(String index, String tier, String source) {
        Settings.Builder settings = Settings.builder().put(indexSettings(1, 0).build());
        if (tier != null) {
            settings.put(DataTier.TIER_PREFERENCE, tier);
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

    private String extract(QueryBuilder extraFilters) throws IOException {
        Job.Builder jobBuilder = new Job.Builder("esql-extra-filter-job");
        jobBuilder.setAnalysisConfig(
            new AnalysisConfig.Builder(Collections.singletonList(new Detector.Builder("count", null).build())).setBucketSpan(
                TimeValue.timeValueDays(1)
            )
        );
        jobBuilder.setDataDescription(new DataDescription.Builder().setTimeField("@timestamp").setTimeFormat(DataDescription.EPOCH_MS));
        Job job = jobBuilder.build(new Date());
        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-extra-filter-datafeed", job.getId()).setEsqlQuery(
            "FROM esql-tier-* | KEEP @timestamp, source"
        ).setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig()).build();

        PlainActionFuture<DataExtractorFactory> factory = new PlainActionFuture<>();
        EsqlDataExtractorFactory.create(
            client(),
            datafeed,
            job,
            new DatafeedTimingStatsReporter(new DatafeedTimingStats(job.getId()), (stats, refreshPolicy, listener) -> {}),
            extraFilters,
            factory
        );
        DataExtractor extractor = factory.actionGet().newExtractor(0L, 10_000L);
        DataExtractor.Result result = extractor.next();
        return result.data().isPresent() ? new String(result.data().get().readAllBytes(), StandardCharsets.UTF_8) : "";
    }
}
