/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.chunked;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ChunkedDataExtractorFactoryTests extends ESTestCase {

    private DataExtractorFactory dataExtractorFactory;

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    @Before
    public void setUpMocks() {
        dataExtractorFactory = mock(DataExtractorFactory.class);
    }

    public void testNewExtractor_GivenAlignedTimes() {
        ChunkedDataExtractorFactory factory = createFactory(1000L);

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(2000, 5000);

        assertThat(dataExtractor.getContext().start(), equalTo(2000L));
        assertThat(dataExtractor.getContext().end(), equalTo(5000L));
    }

    public void testNewExtractor_GivenNonAlignedTimes() {
        ChunkedDataExtractorFactory factory = createFactory(1000L);

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(3980, 9200);

        assertThat(dataExtractor.getContext().start(), equalTo(4000L));
        assertThat(dataExtractor.getContext().end(), equalTo(9000L));
    }

    public void testDslWindowInsideSingleHistogramBucketShouldBeEmpty() {
        ChunkedDataExtractorFactory factory = createFactory(1000L);

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(2500, 2700);

        assertThat(dataExtractor.getContext().start(), equalTo(3000L));
        assertThat(dataExtractor.getContext().end(), equalTo(2000L));
        assertThat(dataExtractor.hasNext(), is(false));
    }

    public void testIntervalTimeAligner() {
        ChunkedDataExtractorContext.TimeAligner timeAligner = ChunkedDataExtractorFactory.newIntervalTimeAligner(100L);
        assertThat(timeAligner.alignToFloor(300L), equalTo(300L));
        assertThat(timeAligner.alignToFloor(301L), equalTo(300L));
        assertThat(timeAligner.alignToFloor(399L), equalTo(300L));
        assertThat(timeAligner.alignToFloor(400L), equalTo(400L));
        assertThat(timeAligner.alignToCeil(300L), equalTo(300L));
        assertThat(timeAligner.alignToCeil(301L), equalTo(400L));
        assertThat(timeAligner.alignToCeil(399L), equalTo(400L));
        assertThat(timeAligner.alignToCeil(400L), equalTo(400L));
    }

    public void testIdentityTimeAligner() {
        ChunkedDataExtractorContext.TimeAligner timeAligner = ChunkedDataExtractorFactory.newIdentityTimeAligner();
        assertThat(timeAligner.alignToFloor(300L), equalTo(300L));
        assertThat(timeAligner.alignToFloor(301L), equalTo(301L));
        assertThat(timeAligner.alignToFloor(399L), equalTo(399L));
        assertThat(timeAligner.alignToFloor(400L), equalTo(400L));
        assertThat(timeAligner.alignToCeil(300L), equalTo(300L));
        assertThat(timeAligner.alignToCeil(301L), equalTo(301L));
        assertThat(timeAligner.alignToCeil(399L), equalTo(399L));
        assertThat(timeAligner.alignToCeil(400L), equalTo(400L));
    }

    public void testEsqlWindowShouldAlignToDescribeInterval() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueSeconds(1));

        WindowArgs dataExtractor = windowArgs(factory, 3_980L, 9_200L);

        assertThat(dataExtractor.start(), equalTo(3_000L));
        assertThat(dataExtractor.end(), equalTo(9_000L));
    }

    public void testEsqlWindowShouldIncludeBucketContainingUnalignedStart() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1));

        // start 09:14:53 inside the [09:00, 10:00) bucket: that bucket (emitted with time 09:00) must not be dropped
        long start = Duration.ofHours(9).plusMinutes(14).plusSeconds(53).toMillis();
        WindowArgs dataExtractor = windowArgs(factory, start, Duration.ofHours(10).toMillis());

        assertThat(dataExtractor.start(), equalTo(Duration.ofHours(9).toMillis()));
        assertThat(dataExtractor.end(), equalTo(Duration.ofHours(10).toMillis()));
    }

    public void testEsqlResumeFromEndStampedRecordShouldStartAtNextBucketBoundary() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1));
        long hour = Duration.ofHours(1).toMillis();

        // Last emitted row is end-stamped (bucket 09:00 stamped 09:59:59.999). DatafeedJobBuilder turns it into
        // lastEnd = record + interval - 1, and DatafeedJob resumes at lastEnd + 1.
        long endStampedResume = (10 * hour - 1) + hour - 1 + 1;
        // Last emitted row is bucket-start stamped (bucket 09:00 stamped 09:00).
        long bucketStartResume = (9 * hour) + hour - 1 + 1;

        long windowEnd = 12 * hour;
        long endStampedStart = windowArgs(factory, endStampedResume, windowEnd).start();
        long bucketStartStart = windowArgs(factory, bucketStartResume, windowEnd).start();

        assertThat(endStampedStart, equalTo(10 * hour));
        assertThat(bucketStartStart, equalTo(10 * hour));
    }

    public void testEsqlWindowInsideSingleBucketShouldBeEmptyRatherThanInverted() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1));

        long windowStart = Duration.ofHours(9).plusMinutes(14).toMillis();
        long windowEnd = Duration.ofHours(9).plusMinutes(29).toMillis();
        WindowArgs dataExtractor = windowArgs(factory, windowStart, windowEnd);

        // the bucket containing the (unaligned) end is still open, so it is never extracted
        assertThat(dataExtractor.start(), equalTo(Duration.ofHours(9).toMillis()));
        assertThat(dataExtractor.end(), equalTo(Duration.ofHours(9).toMillis()));
    }

    public void testEsqlWindowShouldAlignToOneMinuteDescribeInterval() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueMinutes(1));

        WindowArgs dataExtractor = windowArgs(factory, 3_650_000L, 7_250_000L);

        assertThat(dataExtractor.start(), equalTo(3_600_000L));
        assertThat(dataExtractor.end(), equalTo(7_200_000L));
    }

    public void testEsqlWindowShouldAlignToDescribeIntervalShorterThanBucketSpan() {
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), quarterHour, AGGREGATING_ESQL_QUERY, null);

        long start = Duration.ofHours(9).plusMinutes(20).toMillis();
        long end = Duration.ofHours(11).plusMinutes(40).toMillis();
        WindowArgs dataExtractor = windowArgs(factory, start, end);

        assertThat(dataExtractor.start(), equalTo(Duration.ofHours(9).plusMinutes(15).toMillis()));
        assertThat(dataExtractor.end(), equalTo(Duration.ofHours(11).plusMinutes(30).toMillis()));
    }

    public void testEsqlRawQueryShouldKeepUnalignedStartSoAlreadyPostedRowsAreNotReread() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), RAW_ESQL_QUERY);

        // resume at latest_record_time + 1 (09:14:53.001): rows between 09:00 and 09:14:53 were already posted
        long start = Duration.ofHours(9).plusMinutes(14).plusSeconds(53).plusMillis(1).toMillis();
        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(start, Duration.ofHours(12).toMillis());

        assertThat(dataExtractor.getContext().start(), equalTo(start));
        assertThat(dataExtractor.getContext().end(), equalTo(Duration.ofHours(12).toMillis()));
    }

    public void testEsqlRawWindowInsideSingleBucketShouldBeKeptUnaligned() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), RAW_ESQL_QUERY);

        long windowStart = Duration.ofHours(9).plusMinutes(14).toMillis();
        long windowEnd = Duration.ofHours(9).plusMinutes(29).toMillis();
        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(windowStart, windowEnd);

        // raw rows keep source timestamps, so neither edge is moved to a bucket grid
        assertThat(dataExtractor.getContext().start(), equalTo(windowStart));
        assertThat(dataExtractor.getContext().end(), equalTo(windowEnd));
        assertThat(dataExtractor.hasNext(), is(true));
    }

    public void testEsqlSingleChunkSpanShouldBeConfiguredFrequency() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueSeconds(1), "FROM logs", TimeValue.timeValueMinutes(7));

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(0L, 5_000L);

        assertThat(dataExtractor.getContext().hasEsqlQuery(), is(true));
        assertThat(dataExtractor.getContext().singleChunkSpan(), equalTo(TimeValue.timeValueMinutes(7).millis()));
    }

    public void testEsqlSingleChunkSpanShouldDefaultFromBucketSpanWhenFrequencyIsUnset() {
        // A bucket span of up to two minutes defaults the frequency to one minute, which is a multiple of the 1s DESCRIBE interval.
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueSeconds(1), "FROM logs", null);

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(0L, 5_000L);

        assertThat(dataExtractor.getContext().singleChunkSpan(), equalTo(TimeValue.timeValueMinutes(1).millis()));
    }

    public void testEsqlWindowShouldSpanSeveralBucketsOnlyBeyondDescribeIntervalWhenFrequencyIsUnset() {
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), quarterHour, AGGREGATING_ESQL_QUERY, null);

        assertThat(windowArgs(factory, 0L, quarterHour).multiBucket(), is(false));
        assertThat(windowArgs(factory, 0L, 2 * quarterHour).multiBucket(), is(true));
    }

    public void testRawEsqlSingleChunkSpanShouldNotSnapWhenFrequencyIsUnset() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), 0L, "FROM logs", null);

        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) factory.newExtractor(0L, 5_000L);

        assertThat(dataExtractor.getContext().singleChunkSpan(), equalTo(TimeValue.timeValueMinutes(10).millis()));
    }

    public void testEsqlTimeBucketMillisShouldDelegateToInnerFactory() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueSeconds(1));
        when(dataExtractorFactory.timeBucketMillis()).thenReturn(3_600_000L);

        assertThat(factory.timeBucketMillis(), equalTo(3_600_000L));
    }

    public void testAggregatedEsqlUsesWindowedExtractor() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueMinutes(15));
        DataExtractor windowed = mock(DataExtractor.class);
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        when(dataExtractorFactory.newWindowedExtractor(anyLong(), anyLong(), anyLong(), anyBoolean(), anyLong())).thenReturn(windowed);

        assertThat(factory.newExtractor(0L, 12 * quarterHour + 5_000L), sameInstance(windowed));
        WindowArgs args = windowArgs(factory, 0L, 12 * quarterHour + 5_000L);
        assertThat(args.span(), equalTo(quarterHour));
        // The window is longer than the default frequency, so it spans several buckets.
        assertThat(args.multiBucket(), is(true));
        assertThat(args.maxSpan(), equalTo(1000 * quarterHour));
    }

    public void testRawEsqlKeepsChunkedExtractor() {
        ChunkedDataExtractorFactory factory = createEsqlFactory(TimeValue.timeValueHours(1), RAW_ESQL_QUERY);

        assertThat(factory.newExtractor(0L, 5_000L), instanceOf(ChunkedDataExtractor.class));
    }

    public void testDslDatafeedShouldHaveNoSingleChunkSpan() {
        ChunkedDataExtractor dataExtractor = (ChunkedDataExtractor) createFactory(1000L).newExtractor(2000, 5000);

        assertThat(dataExtractor.getContext().hasEsqlQuery(), is(false));
        assertThat(dataExtractor.getContext().singleChunkSpan(), equalTo(0L));
    }

    private record WindowArgs(long start, long end, long span, boolean multiBucket, long maxSpan) {}

    /** Reads the arguments the factory passes to the windowed extractor, which the mocked delegate returns as null. */
    private WindowArgs windowArgs(ChunkedDataExtractorFactory factory, long start, long end) {
        factory.newExtractor(start, end);
        ArgumentCaptor<Long> starts = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> ends = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> spans = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Boolean> multi = ArgumentCaptor.forClass(Boolean.class);
        ArgumentCaptor<Long> maxSpans = ArgumentCaptor.forClass(Long.class);
        verify(dataExtractorFactory, atLeastOnce()).newWindowedExtractor(
            starts.capture(),
            ends.capture(),
            spans.capture(),
            multi.capture(),
            maxSpans.capture()
        );
        return new WindowArgs(starts.getValue(), ends.getValue(), spans.getValue(), multi.getValue(), maxSpans.getValue());
    }

    private static final String RAW_ESQL_QUERY = "FROM logs";
    private static final String AGGREGATING_ESQL_QUERY = "FROM logs | STATS c = COUNT(*) BY bucket = BUCKET(@timestamp, 1 hour)";

    private ChunkedDataExtractorFactory createEsqlFactory(TimeValue bucketSpan) {
        return createEsqlFactory(bucketSpan, AGGREGATING_ESQL_QUERY);
    }

    private ChunkedDataExtractorFactory createEsqlFactory(TimeValue bucketSpan, String esqlQuery) {
        return createEsqlFactory(bucketSpan, esqlQuery, null);
    }

    /** DESCRIBE reports the bucket span as the time column's interval for the aggregating query, and no interval for a raw query. */
    private ChunkedDataExtractorFactory createEsqlFactory(TimeValue bucketSpan, String esqlQuery, TimeValue frequency) {
        return createEsqlFactory(bucketSpan, esqlQuery.equals(AGGREGATING_ESQL_QUERY) ? bucketSpan.millis() : 0L, esqlQuery, frequency);
    }

    private ChunkedDataExtractorFactory createEsqlFactory(
        TimeValue bucketSpan,
        long timeBucketMillis,
        String esqlQuery,
        TimeValue frequency
    ) {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Detector.Builder detectorBuilder = new Detector.Builder();
        detectorBuilder.setFunction("count");
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Arrays.asList(detectorBuilder.build()));
        analysisConfig.setBucketSpan(bucketSpan);
        Job.Builder jobBuilder = new Job.Builder("foo");
        jobBuilder.setDataDescription(dataDescription);
        jobBuilder.setAnalysisConfig(analysisConfig);
        DatafeedConfig.Builder datafeedConfigBuilder = new DatafeedConfig.Builder("foo-feed", jobBuilder.getId());
        datafeedConfigBuilder.setEsqlQuery(esqlQuery);
        when(dataExtractorFactory.timeBucketMillis()).thenReturn(timeBucketMillis);
        if (frequency != null) {
            datafeedConfigBuilder.setFrequency(frequency);
        }
        return new ChunkedDataExtractorFactory(
            datafeedConfigBuilder.build(),
            jobBuilder.build(new Date()),
            xContentRegistry(),
            dataExtractorFactory
        );
    }

    private ChunkedDataExtractorFactory createFactory(long histogramInterval) {
        AggregatorFactories.Builder aggs = new AggregatorFactories.Builder().addAggregator(
            AggregationBuilders.histogram("time")
                .field("time")
                .interval(histogramInterval)
                .subAggregation(AggregationBuilders.max("time").field("time"))
        );
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Detector.Builder detectorBuilder = new Detector.Builder();
        detectorBuilder.setFunction("sum");
        detectorBuilder.setFieldName("value");
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Arrays.asList(detectorBuilder.build()));
        analysisConfig.setSummaryCountFieldName("doc_count");
        Job.Builder jobBuilder = new Job.Builder("foo");
        jobBuilder.setDataDescription(dataDescription);
        jobBuilder.setAnalysisConfig(analysisConfig);
        DatafeedConfig.Builder datafeedConfigBuilder = new DatafeedConfig.Builder("foo-feed", jobBuilder.getId());
        datafeedConfigBuilder.setParsedAggregations(aggs);
        datafeedConfigBuilder.setIndices(Arrays.asList("my_index"));
        return new ChunkedDataExtractorFactory(
            datafeedConfigBuilder.build(),
            jobBuilder.build(new Date()),
            xContentRegistry(),
            dataExtractorFactory
        );
    }
}
