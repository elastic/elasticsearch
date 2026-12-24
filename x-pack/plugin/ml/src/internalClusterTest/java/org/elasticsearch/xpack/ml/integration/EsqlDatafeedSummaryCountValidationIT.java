/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.core.ml.action.PutDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.PutJobAction;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.plugin.EsqlCorePlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.Collections;
import java.util.Set;

import static org.elasticsearch.test.NodeRoles.onlyRoles;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The PUT probe filters {@code DESCRIBE} on the time column and the summary count column. With two different names the filter
 * is evaluated as a keyword {@code IN}, which needs the {@code mapper-version} classes on the plugin classpath. The node churn IT
 * has no summary count column, so it cannot see this case.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlDatafeedSummaryCountValidationIT extends BaseMlIntegTestCase {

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

    public void testPutDatafeedWithDistinctSummaryCountColumnShouldPass() throws Exception {
        startCluster();
        String indexName = createIndex("esql-summary-count-data");
        putJob("esql-summary-count-job", "@timestamp", true);

        // The delayed data check is enabled by default, so the probe requires both "@timestamp" and "doc_count".
        // The time column is computed, so the source probe also runs and finds @timestamp in the index.
        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-summary-count-job-datafeed", "esql-summary-count-job").setEsqlQuery(
            "FROM " + indexName + " | STATS doc_count = COUNT(*) BY @timestamp = BUCKET(@timestamp, 1 hour)"
        ).build();

        PutDatafeedAction.Response response = client().execute(PutDatafeedAction.INSTANCE, new PutDatafeedAction.Request(datafeed))
            .actionGet();
        assertThat(response.getResponse().getId(), equalTo("esql-summary-count-job-datafeed"));
    }

    public void testPutDatafeedWithComputedTimeColumnThatIsNotASourceFieldShouldFail() throws Exception {
        startCluster();
        String indexName = createIndex("esql-computed-time-data");
        putJob("esql-computed-time-job", "t", true);

        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-computed-time-job-datafeed", "esql-computed-time-job").setEsqlQuery(
            "FROM " + indexName + " | STATS doc_count = COUNT(*) BY t = BUCKET(@timestamp, 1 hour)"
        ).build();

        ElasticsearchStatusException failure = expectThrows(
            ElasticsearchStatusException.class,
            () -> client().execute(PutDatafeedAction.INSTANCE, new PutDatafeedAction.Request(datafeed)).actionGet()
        );
        assertThat(failure.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("time column [t] is computed and is not a field of the source"));
    }

    public void testPutDatafeedWithPromqlStepTimeColumnShouldFail() throws Exception {
        assumeTrue("PromQL must be enabled", EsqlCapabilities.Cap.PROMQL_COMMAND_V0.isEnabled());
        startCluster();
        String indexName = "esql-promql-time-data";
        assertAcked(
            indicesAdmin().prepareCreate(indexName)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", "host")
                        .put("index.time_series.start_time", "2024-05-01T00:00:00Z")
                        .put("index.time_series.end_time", "2024-06-01T00:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=double,time_series_metric=gauge"
                )
        );
        putJob("esql-promql-job", "step", false);

        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-promql-job-datafeed", "esql-promql-job").setEsqlQuery(
            "PROMQL index="
                + indexName
                + " start=\"2024-05-10T00:00:00.000Z\" end=\"2024-05-10T06:00:00.000Z\" step=1h"
                + " avg_cpu=(avg(avg_over_time(cpu[1h])))"
        ).setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig()).build();

        ElasticsearchStatusException failure = expectThrows(
            ElasticsearchStatusException.class,
            () -> client().execute(PutDatafeedAction.INSTANCE, new PutDatafeedAction.Request(datafeed)).actionGet()
        );
        assertThat(failure.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("time column [step] is computed and is not a field of the source"));
    }

    private void startCluster() throws Exception {
        internalCluster().ensureAtMostNumDataNodes(0);
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(onlyRoles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE)));
        ensureStableCluster(2);
    }

    private String createIndex(String indexName) {
        assertAcked(indicesAdmin().prepareCreate(indexName).setMapping("@timestamp", "type=date"));
        return indexName;
    }

    private void putJob(String jobId, String timeField, boolean withSummaryCount) {
        Detector.Builder detector = new Detector.Builder("count", null);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Collections.singletonList(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueHours(1));
        if (withSummaryCount) {
            analysisConfig.setSummaryCountFieldName("doc_count");
        }
        Job.Builder job = new Job.Builder(jobId);
        job.setAnalysisConfig(analysisConfig);
        job.setDataDescription(new DataDescription.Builder().setTimeField(timeField).setTimeFormat(DataDescription.EPOCH_MS));
        client().execute(PutJobAction.INSTANCE, new PutJobAction.Request(job)).actionGet();
    }
}
