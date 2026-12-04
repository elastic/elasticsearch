/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.process.autodetect.state.DataCounts;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class EsqlDatafeedWindowingIT extends MlNativeAutodetectIntegTestCase {

    private static final String TRUNCATION_SETTING = "esql.query.result_truncation_max_size";
    private static final TimeValue BUCKET_SPAN = TimeValue.timeValueMinutes(15);
    private static final int HOSTS = 25_000;
    private static final int BUCKETS = 8;
    private static final long BASE_TIME = 1_000_000 * BUCKET_SPAN.millis();

    @Before
    public void assumeEsqlDatafeedsEnabled() {
        assumeTrue("ES|QL datafeeds feature flag must be enabled", MachineLearning.ESQL_DATAFEEDS_FEATURE_FLAG.isEnabled());
    }

    @After
    public void cleanup() {
        updateClusterSettings(Settings.builder().putNull(TRUNCATION_SETTING));
        cleanUp();
    }

    public void testAggregatedManyGroupsPerBucket() throws Exception {
        String index = "esql-windowing-groups";
        String jobId = "esql-windowing-job";
        String datafeedId = jobId + "-datafeed";
        updateClusterSettings(Settings.builder().put(TRUNCATION_SETTING, 100_000));
        client().admin().indices().prepareCreate(index).setMapping("@timestamp", "type=date", "host", "type=keyword").get();
        for (int bucket = 0; bucket < BUCKETS; bucket++) {
            indexHosts(index, BASE_TIME + bucket * BUCKET_SPAN.millis() + 1_000L);
        }

        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(
            Collections.singletonList(new Detector.Builder("count", null).build())
        );
        analysisConfig.setBucketSpan(BUCKET_SPAN);
        analysisConfig.setSummaryCountFieldName("c");
        putJob(
            new Job.Builder(jobId).setAnalysisConfig(analysisConfig)
                .setDataDescription(new DataDescription.Builder().setTimeField("@timestamp"))
        );
        putDatafeed(
            new DatafeedConfig.Builder(datafeedId, jobId).setEsqlQuery(
                "FROM " + index + " | STATS c = COUNT(*) BY @timestamp = BUCKET(@timestamp, 15 minutes), host"
            ).setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig()).build()
        );
        openJob(jobId);

        startDatafeed(datafeedId, BASE_TIME, BASE_TIME + BUCKETS * BUCKET_SPAN.millis());

        long expected = (long) HOSTS * BUCKETS;
        assertBusy(() -> {
            DataCounts dataCounts = getJobStats(jobId).get(0).getDataCounts();
            assertThat(dataCounts.getProcessedRecordCount(), equalTo(expected));
            assertThat(dataCounts.getOutOfOrderTimeStampCount(), equalTo(0L));
        }, 300, TimeUnit.SECONDS);
        waitUntilJobIsClosed(jobId, TimeValue.timeValueSeconds(60));
        assertThat(fetchAllAuditMessages(jobId).toString(), not(containsString("which is its row limit")));
    }

    private void indexHosts(String index, long eventTime) {
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int host = 0; host < HOSTS; host++) {
            bulk.add(new IndexRequest(index).source("@timestamp", eventTime, "host", "host-" + host));
        }
        BulkResponse response = bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        for (BulkItemResponse item : response) {
            assertFalse(item.getFailureMessage(), item.isFailed());
        }
    }
}
