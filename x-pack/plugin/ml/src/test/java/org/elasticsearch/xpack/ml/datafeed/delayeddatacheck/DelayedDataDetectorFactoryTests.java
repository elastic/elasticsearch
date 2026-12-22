/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlBucketEventCounter;

import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.concurrent.Semaphore;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;

public class DelayedDataDetectorFactoryTests extends ESTestCase {

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    public void testWindowOutsideBucketSpanLimitsShouldFailAndOtherwiseBuildDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2));

        DatafeedConfig datafeedConfig = createDatafeed(false, null);

        // Should not throw
        assertThat(
            DelayedDataDetectorFactory.buildDetector(job, datafeedConfig, mock(Client.class), xContentRegistry()),
            instanceOf(NullDelayedDataDetector.class)
        );

        datafeedConfig = createDatafeed(true, TimeValue.timeValueMinutes(10));

        // Should not throw
        assertThat(
            DelayedDataDetectorFactory.buildDetector(job, datafeedConfig, mock(Client.class), xContentRegistry()),
            instanceOf(DatafeedDelayedDataDetector.class)
        );

        DatafeedConfig tooSmallDatafeedConfig = createDatafeed(true, TimeValue.timeValueSeconds(1));
        IllegalArgumentException e = ESTestCase.expectThrows(
            IllegalArgumentException.class,
            () -> DelayedDataDetectorFactory.buildDetector(job, tooSmallDatafeedConfig, mock(Client.class), xContentRegistry())
        );
        assertEquals(Messages.getMessage(Messages.DATAFEED_CONFIG_DELAYED_DATA_CHECK_TOO_SMALL, "1s", "2s"), e.getMessage());

        DatafeedConfig tooBigDatafeedConfig = createDatafeed(true, TimeValue.timeValueHours(12));
        e = ESTestCase.expectThrows(
            IllegalArgumentException.class,
            () -> DelayedDataDetectorFactory.buildDetector(job, tooBigDatafeedConfig, mock(Client.class), xContentRegistry())
        );
        assertEquals(Messages.getMessage(Messages.DATAFEED_CONFIG_DELAYED_DATA_CHECK_SPANS_TOO_MANY_BUCKETS, "12h", "2s"), e.getMessage());

        Job withBigBucketSpan = createJob(TimeValue.timeValueHours(1));
        datafeedConfig = createDatafeed(true, null);

        // Should not throw
        DelayedDataDetector delayedDataDetector = DelayedDataDetectorFactory.buildDetector(
            withBigBucketSpan,
            datafeedConfig,
            mock(Client.class),
            xContentRegistry()
        );
        assertThat(delayedDataDetector.getWindow(), equalTo(TimeValue.timeValueHours(1).millis() * 8));

        datafeedConfig = createDatafeed(true, null);

        // Should not throw
        delayedDataDetector = DelayedDataDetectorFactory.buildDetector(job, datafeedConfig, mock(Client.class), xContentRegistry());
        assertThat(delayedDataDetector.getWindow(), equalTo(TimeValue.timeValueHours(2).millis()));

    }

    public void testNormalizedConfigShouldDemoteCpsIndicesOptionsOnDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2));
        IndicesOptions cpsOptions = IndicesOptions.builder(IndicesOptions.STRICT_EXPAND_OPEN)
            .crossProjectModeOptions(new IndicesOptions.CrossProjectModeOptions(true))
            .build();
        DatafeedConfig persisted = new DatafeedConfig.Builder("id", "jobId").setIndices(List.of("index1"))
            .setIndicesOptions(cpsOptions)
            .setProjectRouting("_alias:prod-*")
            .setDelayedDataCheckConfig(DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueMinutes(10)))
            .build();
        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", false).build()
        );
        DatafeedConfig effective = DatafeedConfig.withCrossProjectModeIfEnabled(persisted, decider, true);
        DatafeedDelayedDataDetector detector = (DatafeedDelayedDataDetector) DelayedDataDetectorFactory.buildDetector(
            job,
            effective,
            mock(Client.class),
            xContentRegistry()
        );
        SearchBucketEventCounter counter = (SearchBucketEventCounter) detector.getBucketEventCounter();
        assertThat(counter.getIndicesOptions().resolveCrossProjectIndexExpression(), equalTo(false));
    }

    public void testMeasurementShouldBeBuiltForBucketSpansBelowOneHourWithTheCheckEnabled() {
        DatafeedConfig enabled = createDatafeed(true, null);
        long frequencyMs = TimeValue.timeValueMinutes(1).millis();

        assertThat(buildMeasurement(createJob(TimeValue.timeValueMinutes(15)), enabled, frequencyMs), notNullValue());
        assertThat(buildMeasurement(createJob(TimeValue.timeValueMinutes(59)), enabled, frequencyMs), notNullValue());
        assertThat(buildMeasurement(createJob(TimeValue.timeValueHours(1)), enabled, frequencyMs), nullValue());
        assertThat(buildMeasurement(createJob(TimeValue.timeValueMinutes(15)), createDatafeed(false, null), frequencyMs), nullValue());
    }

    private QueryDelayMeasurement buildMeasurement(Job job, DatafeedConfig datafeedConfig, long frequencyMs) {
        return DelayedDataDetectorFactory.buildQueryDelayMeasurement(
            job,
            datafeedConfig,
            frequencyMs,
            mock(Client.class),
            xContentRegistry(),
            new Semaphore(2)
        );
    }

    private Job createJob(TimeValue bucketSpan) {
        return createJob(bucketSpan, null);
    }

    private Job createJob(TimeValue bucketSpan, String summaryCountField) {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        dataDescription.setTimeFormat(DataDescription.EPOCH_MS);

        Detector.Builder d = new Detector.Builder("count", null);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Collections.singletonList(d.build()));
        analysisConfig.setBucketSpan(bucketSpan);
        analysisConfig.setSummaryCountFieldName(summaryCountField);

        Job.Builder builder = new Job.Builder();
        builder.setId("test-job");
        builder.setAnalysisConfig(analysisConfig);
        builder.setDataDescription(dataDescription);
        return builder.build(new Date());
    }

    private DatafeedConfig createDatafeed(boolean shouldDetectDelayedData, TimeValue delayedDatacheckWindow) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("id", "jobId");
        builder.setIndices(Collections.singletonList("index1"));

        if (shouldDetectDelayedData) {
            builder.setDelayedDataCheckConfig(DelayedDataCheckConfig.enabledDelayedDataCheckConfig(delayedDatacheckWindow));
        } else {
            builder.setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig());
        }
        return builder.build();
    }

    public void testBuilderGivenEsqlDatafeedAndDelayedDataCheckEnabledShouldReturnEsqlDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2), "event_count");
        DatafeedConfig datafeedConfig = createEsqlDatafeed(
            DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueMinutes(10))
        );
        DelayedDataDetector detector = DelayedDataDetectorFactory.buildDetector(
            job,
            datafeedConfig,
            mock(Client.class),
            xContentRegistry()
        );

        assertThat(detector, instanceOf(DatafeedDelayedDataDetector.class));
        assertThat(((DatafeedDelayedDataDetector) detector).getBucketEventCounter(), instanceOf(EsqlBucketEventCounter.class));
        assertThat(detector.getWindow(), equalTo(TimeValue.timeValueMinutes(10).millis()));
    }

    public void testBuilderGivenEsqlDatafeedAndDefaultDelayedDataCheckShouldReturnEsqlDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2), "event_count");
        DatafeedConfig datafeedConfig = createEsqlDatafeed(null);

        DelayedDataDetector detector = DelayedDataDetectorFactory.buildDetector(
            job,
            datafeedConfig,
            mock(Client.class),
            xContentRegistry()
        );

        assertThat(((DatafeedDelayedDataDetector) detector).getBucketEventCounter(), instanceOf(EsqlBucketEventCounter.class));
    }

    public void testBuilderGivenEsqlDatafeedAndDelayedDataCheckDisabledShouldReturnNullDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2), null);
        DatafeedConfig datafeedConfig = createEsqlDatafeed(DelayedDataCheckConfig.disabledDelayedDataCheckConfig());

        DelayedDataDetector detector = DelayedDataDetectorFactory.buildDetector(
            job,
            datafeedConfig,
            mock(Client.class),
            xContentRegistry()
        );

        assertThat(detector, instanceOf(NullDelayedDataDetector.class));
    }

    public void testBuilderGivenEsqlDatafeedWithoutSummaryCountFieldShouldReturnRowCountingDetector() {
        Job job = createJob(TimeValue.timeValueSeconds(2), null);
        DatafeedConfig datafeedConfig = createEsqlDatafeed(
            DelayedDataCheckConfig.enabledDelayedDataCheckConfig(TimeValue.timeValueMinutes(10))
        );

        DelayedDataDetector detector = DelayedDataDetectorFactory.buildDetector(
            job,
            datafeedConfig,
            mock(Client.class),
            xContentRegistry()
        );

        assertThat(((DatafeedDelayedDataDetector) detector).getBucketEventCounter(), instanceOf(EsqlBucketEventCounter.class));
    }

    private DatafeedConfig createEsqlDatafeed(DelayedDataCheckConfig delayedDataCheckConfig) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("id", "jobId");
        builder.setEsqlQuery("FROM index1");
        if (delayedDataCheckConfig != null) {
            builder.setDelayedDataCheckConfig(delayedDataCheckConfig);
        }
        return builder.build();
    }

}
