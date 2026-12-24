/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class EsqlDataExtractorFactoryTests extends ESTestCase {

    private static final String ESQL_QUERY =
        "FROM logs | STATS avg_bytes = AVG(bytes), doc_count = COUNT(*) BY @timestamp = BUCKET(@timestamp, 1 hour)";
    private static final String TIME_FIELD = "@timestamp";
    private static final TimeColumn RAW_TIME_COLUMN = new TimeColumn(TIME_FIELD, 0L);
    private static final String SUMMARY_COUNT_FIELD = "doc_count";

    private Client client;
    private DatafeedTimingStatsReporter timingStatsReporter;

    @Before
    public void setUpMocks() {
        client = mock(Client.class);
        timingStatsReporter = mock(DatafeedTimingStatsReporter.class);
    }

    public void testNewExtractorShouldMapContextFields() {
        Job job = buildJob("job-1", TIME_FIELD, null);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", null, null);
        EsqlDataExtractorFactory factory = new EsqlDataExtractorFactory(
            client,
            datafeed,
            job,
            timingStatsReporter,
            RAW_TIME_COLUMN,
            null,
            EsqlColumnProjection.NONE
        );

        EsqlDataExtractor extractor = factory.newEsqlExtractor(1000L, 2000L);

        assertThat(extractor, notNullValue());
        assertThat(extractor.getEndTime(), equalTo(2000L));
        EsqlDataExtractorContext context = extractor.getContext();
        assertThat(context.jobId(), equalTo("job-1"));
        assertThat(context.esqlQuery(), equalTo(ESQL_QUERY));
        assertThat(context.timeField(), equalTo(TIME_FIELD));
        assertThat(context.start(), equalTo(1000L));
        assertThat(context.end(), equalTo(2000L));
        assertThat(context.requiredSummaryCountField(), nullValue());
        assertThat(context.projectRouting(), nullValue());
        assertThat(context.extraFilters(), nullValue());
    }

    public void testNewExtractorShouldReadTheWindowInWindows() {
        TimeColumn bucketed = new TimeColumn(TIME_FIELD, TimeValue.timeValueMinutes(15).millis());
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueMinutes(15), bucketed, null);

        DataExtractor extractor = factory.newExtractor(0L, 900_000L);

        assertThat(extractor, instanceOf(EsqlWindowedDataExtractor.class));
        assertThat(extractor.getEndTime(), equalTo(900_000L));
    }

    public void testWindowShouldAlignToDescribeInterval() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueSeconds(1), bucketed(1_000L), null);

        EsqlDataExtractorFactory.Window window = factory.windowOf(3_980L, 9_200L);

        assertThat(window.start(), equalTo(3_000L));
        assertThat(window.end(), equalTo(9_000L));
    }

    public void testWindowShouldIncludeBucketContainingUnalignedStart() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), bucketed(HOUR_MS), null);

        // start 09:14:53 inside the [09:00, 10:00) bucket: that bucket (emitted with time 09:00) must not be dropped
        long start = Duration.ofHours(9).plusMinutes(14).plusSeconds(53).toMillis();
        EsqlDataExtractorFactory.Window window = factory.windowOf(start, Duration.ofHours(10).toMillis());

        assertThat(window.start(), equalTo(Duration.ofHours(9).toMillis()));
        assertThat(window.end(), equalTo(Duration.ofHours(10).toMillis()));
    }

    public void testResumeFromEndStampedRecordShouldStartAtNextBucketBoundary() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), bucketed(HOUR_MS), null);

        // Last emitted row is end-stamped (bucket 09:00 stamped 09:59:59.999). DatafeedJobBuilder turns it into
        // lastEnd = record + interval - 1, and DatafeedJob resumes at lastEnd + 1.
        long endStampedResume = (10 * HOUR_MS - 1) + HOUR_MS - 1 + 1;
        // Last emitted row is bucket-start stamped (bucket 09:00 stamped 09:00).
        long bucketStartResume = (9 * HOUR_MS) + HOUR_MS - 1 + 1;

        assertThat(factory.windowOf(endStampedResume, 12 * HOUR_MS).start(), equalTo(10 * HOUR_MS));
        assertThat(factory.windowOf(bucketStartResume, 12 * HOUR_MS).start(), equalTo(10 * HOUR_MS));
    }

    public void testWindowInsideSingleBucketShouldBeEmptyRatherThanInverted() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), bucketed(HOUR_MS), null);

        long windowStart = Duration.ofHours(9).plusMinutes(14).toMillis();
        long windowEnd = Duration.ofHours(9).plusMinutes(29).toMillis();
        EsqlDataExtractorFactory.Window window = factory.windowOf(windowStart, windowEnd);

        // the bucket containing the (unaligned) end is still open, so it is never extracted
        assertThat(window.start(), equalTo(Duration.ofHours(9).toMillis()));
        assertThat(window.end(), equalTo(Duration.ofHours(9).toMillis()));
    }

    public void testWindowShouldAlignToDescribeIntervalShorterThanBucketSpan() {
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), bucketed(quarterHour), null);

        long start = Duration.ofHours(9).plusMinutes(20).toMillis();
        long end = Duration.ofHours(11).plusMinutes(40).toMillis();
        EsqlDataExtractorFactory.Window window = factory.windowOf(start, end);

        assertThat(window.start(), equalTo(Duration.ofHours(9).plusMinutes(15).toMillis()));
        assertThat(window.end(), equalTo(Duration.ofHours(11).plusMinutes(30).toMillis()));
    }

    public void testRawWindowShouldKeepUnalignedStartSoAlreadyPostedRowsAreNotReread() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), RAW_TIME_COLUMN, null);

        // resume at latest_record_time + 1 (09:14:53.001): rows between 09:00 and 09:14:53 were already posted
        long start = Duration.ofHours(9).plusMinutes(14).plusSeconds(53).plusMillis(1).toMillis();
        EsqlDataExtractorFactory.Window window = factory.windowOf(start, Duration.ofHours(12).toMillis());

        assertThat(window.start(), equalTo(start));
        assertThat(window.end(), equalTo(Duration.ofHours(12).toMillis()));
    }

    public void testRawWindowInsideSingleBucketShouldBeKeptUnaligned() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), RAW_TIME_COLUMN, null);

        long windowStart = Duration.ofHours(9).plusMinutes(14).toMillis();
        long windowEnd = Duration.ofHours(9).plusMinutes(29).toMillis();
        EsqlDataExtractorFactory.Window window = factory.windowOf(windowStart, windowEnd);

        // raw rows keep source timestamps, so neither edge is moved to a bucket grid
        assertThat(window.start(), equalTo(windowStart));
        assertThat(window.end(), equalTo(windowEnd));
    }

    public void testWindowShouldSpanSeveralBucketsOnlyBeyondConfiguredFrequency() {
        long frequency = TimeValue.timeValueMinutes(7).millis();
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueSeconds(1), bucketed(1_000L), TimeValue.timeValueMinutes(7));

        assertThat(factory.windowOf(0L, frequency).multiBucket(), is(false));
        assertThat(factory.windowOf(0L, frequency + 1_000L).multiBucket(), is(true));
    }

    public void testWindowFrequencyShouldDefaultFromBucketSpanWhenFrequencyIsUnset() {
        // A bucket span of up to two minutes defaults the frequency to one minute, which is a multiple of the 1s DESCRIBE interval.
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueSeconds(1), bucketed(1_000L), null);
        long frequency = TimeValue.timeValueMinutes(1).millis();

        assertThat(factory.windowOf(0L, frequency).multiBucket(), is(false));
        assertThat(factory.windowOf(0L, frequency + 1_000L).multiBucket(), is(true));
    }

    public void testWindowShouldSpanSeveralBucketsOnlyBeyondDescribeIntervalWhenFrequencyIsUnset() {
        long quarterHour = TimeValue.timeValueMinutes(15).millis();
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), bucketed(quarterHour), null);

        assertThat(factory.windowOf(0L, quarterHour).multiBucket(), is(false));
        assertThat(factory.windowOf(0L, 2 * quarterHour).multiBucket(), is(true));
    }

    public void testRawWindowFrequencyShouldNotSnapWhenFrequencyIsUnset() {
        EsqlDataExtractorFactory factory = windowFactory(TimeValue.timeValueHours(1), RAW_TIME_COLUMN, null);
        long frequency = TimeValue.timeValueMinutes(10).millis();

        assertThat(factory.windowOf(0L, frequency).multiBucket(), is(false));
        assertThat(factory.windowOf(0L, frequency + 1).multiBucket(), is(true));
    }

    private static final long HOUR_MS = TimeValue.timeValueHours(1).millis();

    private static TimeColumn bucketed(long intervalMs) {
        return new TimeColumn(TIME_FIELD, intervalMs);
    }

    private EsqlDataExtractorFactory windowFactory(TimeValue bucketSpan, TimeColumn timeColumn, TimeValue frequency) {
        Detector.Builder detector = new Detector.Builder("count", null);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Arrays.asList(detector.build()));
        analysisConfig.setBucketSpan(bucketSpan);
        Job.Builder jobBuilder = new Job.Builder("job-1");
        jobBuilder.setAnalysisConfig(analysisConfig);
        jobBuilder.setDataDescription(new DataDescription.Builder().setTimeField(TIME_FIELD));
        DatafeedConfig.Builder datafeed = new DatafeedConfig.Builder("datafeed-1", "job-1");
        datafeed.setEsqlQuery(ESQL_QUERY);
        if (frequency != null) {
            datafeed.setFrequency(frequency);
        }
        return new EsqlDataExtractorFactory(
            client,
            datafeed.build(),
            jobBuilder.build(new Date()),
            timingStatsReporter,
            timeColumn,
            null,
            EsqlColumnProjection.NONE
        );
    }

    public void testNewExtractorShouldPassTheExtraFilterIntoContext() {
        Job job = buildJob("job-1", TIME_FIELD, null);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", null, null);
        QueryBuilder extra = QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("_tier", "data_frozen", "data_cold"));
        EsqlDataExtractorFactory factory = new EsqlDataExtractorFactory(
            client,
            datafeed,
            job,
            timingStatsReporter,
            RAW_TIME_COLUMN,
            extra,
            EsqlColumnProjection.NONE
        );

        EsqlDataExtractor extractor = factory.newEsqlExtractor(1000L, 2000L);

        assertThat(extractor.getContext().extraFilters(), sameInstance(extra));
    }

    public void testCreateShouldKeepTheExtraFilterAndPassItToTheExtractors() {
        QueryBuilder extra = QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("_tier", "data_frozen", "data_cold"));
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null)));

        EsqlDataExtractorFactory factory = createFactory(
            runner,
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJob("job-1", TIME_FIELD, null),
            extra
        );

        assertThat(factory.extraFilters(), sameInstance(extra));
        assertThat((factory.newEsqlExtractor(0L, 1000L)).getContext().extraFilters(), sameInstance(extra));
    }

    public void testDelayedDataCheckEnabledShouldSetRequiredSummaryCountFieldOnNewExtractor() {
        Job job = buildJob("job-1", TIME_FIELD, SUMMARY_COUNT_FIELD);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.defaultDelayedDataCheckConfig(), null);
        EsqlDataExtractorFactory factory = new EsqlDataExtractorFactory(
            client,
            datafeed,
            job,
            timingStatsReporter,
            RAW_TIME_COLUMN,
            null,
            EsqlColumnProjection.NONE
        );

        EsqlDataExtractor extractor = factory.newEsqlExtractor(0L, 1000L);

        assertThat(extractor.getContext().requiredSummaryCountField(), equalTo(SUMMARY_COUNT_FIELD));
    }

    public void testNewExtractorShouldPassHeaders() {
        Job job = buildJob("job-1", TIME_FIELD, null);
        Map<String, String> headers = Map.of("es-security-runas-user", "test-user");
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", null, headers);
        EsqlDataExtractorFactory factory = new EsqlDataExtractorFactory(
            client,
            datafeed,
            job,
            timingStatsReporter,
            RAW_TIME_COLUMN,
            null,
            EsqlColumnProjection.NONE
        );

        EsqlDataExtractor extractor = factory.newEsqlExtractor(0L, 1000L);

        assertThat(extractor.getContext().headers(), equalTo(headers));
    }

    public void testProjectRoutingShouldBeCopiedIntoContextOnNewExtractor() {
        Job job = buildJob("job-1", TIME_FIELD, null);
        DatafeedConfig datafeed = buildDatafeedWithProjectRouting("datafeed-1", "job-1", "_alias:_origin");
        EsqlDataExtractorFactory factory = new EsqlDataExtractorFactory(
            client,
            datafeed,
            job,
            timingStatsReporter,
            RAW_TIME_COLUMN,
            null,
            EsqlColumnProjection.NONE
        );

        EsqlDataExtractor extractor = factory.newEsqlExtractor(0L, 1000L);

        assertThat(extractor.getContext().projectRouting(), equalTo("_alias:_origin"));
    }

    public void testCreateShouldRunOneDescribeAndFlagRawQueryAsNotBucketed() {
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null)));

        EsqlDataExtractorFactory factory = createFactory(runner);

        assertThat(factory.timeColumn(), equalTo(RAW_TIME_COLUMN));
        assertThat(factory.timeBucketMillis(), equalTo(0L));
        assertThat(runner.queries, equalTo(List.of(EsqlColumnProjection.describeQuery(ESQL_QUERY, 1))));
        assertThat(runner.params, equalTo(EsqlColumnProjection.describeParams(List.of(TIME_FIELD))));
        assertFalse(factory.projection().isActive());
    }

    public void testCreateShouldProjectToTheJobColumnsWhenTheOutputHasMoreAndPassThemToTheExtractors() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("host.name", "keyword", "attribute", "host.name", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );

        EsqlDataExtractorFactory factory = createFactory(
            runner,
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJobWithFields("job-1", "bytes", "host.name")
        );

        List<String> needed = List.of(TIME_FIELD, "bytes", "host.name");
        assertThat(factory.projection().columns(), equalTo(needed));
        assertThat(runner.queries, equalTo(List.of(EsqlColumnProjection.describeQuery(ESQL_QUERY, 3))));
        assertThat(runner.params, equalTo(EsqlColumnProjection.describeParams(needed)));
        assertThat(factory.newEsqlExtractor(0L, 1000L).getContext().projection(), equalTo(factory.projection()));
    }

    public void testCreateShouldNotProjectWhenANeededColumnIsMissingFromTheOutput() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );

        EsqlDataExtractorFactory factory = createFactory(
            runner,
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJobWithFields("job-1", "bytes", "host.name")
        );

        assertFalse(factory.projection().isActive());
    }

    public void testCreateShouldLogAtInfoWhenANeededColumnIsMissingFromTheOutput() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );
        MockLog.assertThatLogger(() -> {
            assertFalse(
                createFactory(runner, buildDatafeed("datafeed-1", "job-1", null, null), buildJobWithFields("job-1", "bytes", "host.name"))
                    .projection()
                    .isActive()
            );
        },
            EsqlDataExtractorFactory.class,
            new MockLog.SeenEventExpectation(
                "unprojected fallback",
                EsqlDataExtractorFactory.class.getCanonicalName(),
                Level.INFO,
                "without a KEEP projection"
            ),
            new MockLog.SeenEventExpectation(
                "missing column name",
                EsqlDataExtractorFactory.class.getCanonicalName(),
                Level.INFO,
                "host.name"
            )
        );
    }

    public void testCreateShouldAuditAWarningWhenANeededColumnIsMissingFromTheOutput() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );
        AnomalyDetectionAuditor auditor = mock(AnomalyDetectionAuditor.class);

        createFactory(
            runner,
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJobWithFields("job-1", "bytes", "host.name"),
            null,
            auditor
        );

        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(auditor).warning(eq("job-1"), message.capture());
        assertThat(message.getValue(), allOf(containsString("host.name"), containsString("without a KEEP projection")));
    }

    public void testCreateShouldNotAuditWhenEveryNeededColumnIsInTheOutput() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );
        AnomalyDetectionAuditor auditor = mock(AnomalyDetectionAuditor.class);

        createFactory(runner, buildDatafeed("datafeed-1", "job-1", null, null), buildJobWithFields("job-1", "bytes", null), null, auditor);

        verifyNoInteractions(auditor);
    }

    public void testCreateShouldNotLogUnprojectedFallbackWhenProjectionIsActive() {
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null),
                row("bytes", "long", "numeric", "bytes", "mapped", null),
                row("host.name", "keyword", "attribute", "host.name", "mapped", null),
                row("message", "keyword", "attribute", "message", "mapped", null)
            )
        );
        MockLog.assertThatLogger(
            () -> assertTrue(
                createFactory(runner, buildDatafeed("datafeed-1", "job-1", null, null), buildJobWithFields("job-1", "bytes", "host.name"))
                    .projection()
                    .isActive()
            ),
            EsqlDataExtractorFactory.class,
            new MockLog.UnseenEventExpectation(
                "unprojected fallback",
                EsqlDataExtractorFactory.class.getCanonicalName(),
                Level.INFO,
                "without a KEEP projection"
            )
        );
    }

    public void testCreateShouldTakeBucketLengthFromTheIntervalOfTheTimeColumn() {
        assertThat(createFactoryWithInterval("1 hour").timeBucketMillis(), equalTo(TimeValue.timeValueHours(1).millis()));
        assertThat(createFactoryWithInterval("90 minutes").timeBucketMillis(), equalTo(TimeValue.timeValueMinutes(90).millis()));
        assertThat(createFactoryWithInterval("1 day").timeBucketMillis(), equalTo(TimeValue.timeValueDays(1).millis()));
    }

    public void testCreateShouldKeepTheComputedTimeColumnWithItsInterval() {
        TimeColumn timeColumn = createFactoryWithInterval("1 hour").timeColumn();

        assertThat(timeColumn, equalTo(new TimeColumn(TIME_FIELD, TimeValue.timeValueHours(1).millis())));
    }

    public void testCreateShouldFailWhenTimeColumnIsRenamed() {
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", "event.ingested", "renamed", null)));

        Exception e = createFactoryFailure(runner);

        assertThat(e, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) e).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(
            e.getMessage(),
            equalTo(
                Messages.getMessage(
                    Messages.DATAFEED_ESQL_TIME_COLUMN_RENAMED,
                    Messages.getMessage(Messages.DATAFEED_ESQL_SUBJECT_WITH_ID, "datafeed-1"),
                    TIME_FIELD,
                    "event.ingested"
                )
            )
        );
    }

    public void testCreateShouldFailWhenTimeColumnIsBucketedByCalendarInterval() {
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", null, "computed", "1 month")));

        Exception e = createFactoryFailure(runner);

        assertThat(e, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) e).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("1 month"));
    }

    public void testCreateShouldRunDescribeWithDatafeedHeadersAndProjectRouting() {
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", TIME_FIELD, "mapped", null)));
        Map<String, String> headers = Map.of("es-security-runas-user", "test-user");
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("datafeed-1", "job-1");
        builder.setEsqlQuery(ESQL_QUERY);
        builder.setHeaders(headers);
        builder.setProjectRouting("_alias:_origin");

        createFactory(runner, builder.build());

        assertThat(runner.headers, equalTo(headers));
        assertThat(runner.projectRouting, equalTo("_alias:_origin"));
    }

    public void testCreateShouldPropagateDescribeFailure() {
        for (Exception failure : List.<Exception>of(
            new IndexNotFoundException("logs"),
            new ElasticsearchStatusException("forbidden", RestStatus.FORBIDDEN)
        )) {
            assertThat(createFactoryFailure(new StubRunner(failure)), sameInstance(failure));
        }
    }

    public void testCreateShouldDescribeTheSummaryCountColumnWhenTheJobSetsIt() {
        Job job = buildJob("job-1", TIME_FIELD, SUMMARY_COUNT_FIELD);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.defaultDelayedDataCheckConfig(), null);
        StubRunner runner = new StubRunner(
            describeResponse(
                row(TIME_FIELD, "date", "time", null, "computed", null),
                row(SUMMARY_COUNT_FIELD, "long", "count", null, "computed", null)
            )
        );

        createFactory(runner, datafeed, job);

        assertThat(runner.params, equalTo(EsqlColumnProjection.describeParams(List.of(TIME_FIELD, SUMMARY_COUNT_FIELD))));
    }

    public void testCreateShouldFailWhenTimeColumnIsBucketedAndJobHasNoSummaryCountField() {
        Exception failure = createFactoryFailure(
            new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", null, "computed", "1 hour"))),
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJob("job-1", TIME_FIELD, null)
        );

        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(failure.getMessage(), containsString("summary_count_field_name"));
    }

    public void testCreateShouldFailWhenTimeColumnIsNotDate() {
        Exception failure = createFactoryFailure(
            new StubRunner(describeResponse(row(TIME_FIELD, "keyword", null, null, "computed", null)))
        );

        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("[" + TIME_FIELD + "]"));
        assertThat(failure.getMessage(), containsString("keyword"));
    }

    public void testCreateShouldFailWhenRequiredSummaryCountColumnIsMissing() {
        Job job = buildJob("job-1", TIME_FIELD, SUMMARY_COUNT_FIELD);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.defaultDelayedDataCheckConfig(), null);
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", null, "computed", null)));

        Exception failure = createFactoryFailure(runner, datafeed, job);

        assertThat(failure.getMessage(), containsString(SUMMARY_COUNT_FIELD));
    }

    public void testCreateShouldFailWhenSummaryCountColumnIsMissingAndDelayedDataCheckIsDisabled() {
        Job job = buildJob("job-1", TIME_FIELD, SUMMARY_COUNT_FIELD);
        DatafeedConfig datafeed = buildDatafeed("datafeed-1", "job-1", DelayedDataCheckConfig.disabledDelayedDataCheckConfig(), null);
        StubRunner runner = new StubRunner(describeResponse(row(TIME_FIELD, "date", "time", null, "computed", null)));

        Exception failure = createFactoryFailure(runner, datafeed, job);

        // Autodetect reports the missing field for every row, so the column is required with or without the delayed data check.
        assertThat(failure.getMessage(), containsString(SUMMARY_COUNT_FIELD));
    }

    public void testCreateShouldFailWhenOnlyRemoteWasSkippedWithoutDescribeRows() {
        EsqlQueryResponse response = describeResponse(List.of(new EsqlClusterInfo("east", "logs-*", EsqlClusterInfo.Status.SKIPPED)));

        Exception failure = createFactoryFailure(new StubRunner(response));

        assertThat(failure, instanceOf(ElasticsearchStatusException.class));
        assertThat(((ElasticsearchStatusException) failure).status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failure.getMessage(), containsString("[east]"));
        assertThat(failure.getMessage(), containsString("[" + TIME_FIELD + "]"));
    }

    private EsqlDataExtractorFactory createFactoryWithInterval(String interval) {
        // A bucketed time column means aggregated rows, so the job must set summary_count_field_name.
        return createFactory(
            new StubRunner(
                describeResponse(
                    row(TIME_FIELD, "date", "time", null, "computed", interval),
                    row(SUMMARY_COUNT_FIELD, "long", "metric", null, "computed", null)
                )
            ),
            buildDatafeed("datafeed-1", "job-1", null, null),
            buildJob("job-1", TIME_FIELD, SUMMARY_COUNT_FIELD)
        );
    }

    private EsqlDataExtractorFactory createFactory(StubRunner runner) {
        return createFactory(runner, buildDatafeed("datafeed-1", "job-1", null, null));
    }

    private EsqlDataExtractorFactory createFactory(StubRunner runner, DatafeedConfig datafeed) {
        return createFactory(runner, datafeed, buildJob("job-1", TIME_FIELD, null));
    }

    private EsqlDataExtractorFactory createFactory(StubRunner runner, DatafeedConfig datafeed, Job job) {
        return createFactory(runner, datafeed, job, null);
    }

    private EsqlDataExtractorFactory createFactory(StubRunner runner, DatafeedConfig datafeed, Job job, QueryBuilder extraFilters) {
        return createFactory(runner, datafeed, job, extraFilters, null);
    }

    private EsqlDataExtractorFactory createFactory(
        StubRunner runner,
        DatafeedConfig datafeed,
        Job job,
        QueryBuilder extraFilters,
        AnomalyDetectionAuditor auditor
    ) {
        AtomicReference<DataExtractorFactory> onResponse = new AtomicReference<>();
        AtomicReference<Exception> onFailure = new AtomicReference<>();
        EsqlDataExtractorFactory.create(
            runner,
            client,
            datafeed,
            job,
            timingStatsReporter,
            extraFilters,
            auditor,
            ActionListener.wrap(onResponse::set, onFailure::set)
        );
        assertThat(onFailure.get(), nullValue());
        assertThat(onResponse.get(), instanceOf(EsqlDataExtractorFactory.class));
        EsqlDataExtractorFactory factory = (EsqlDataExtractorFactory) onResponse.get();
        assertThat(factory.client(), equalTo(client));
        assertThat(factory.datafeed(), equalTo(datafeed));
        assertThat(factory.job(), equalTo(job));
        assertThat(factory.timingStatsReporter(), equalTo(timingStatsReporter));
        return factory;
    }

    private Exception createFactoryFailure(StubRunner runner) {
        return createFactoryFailure(runner, buildDatafeed("datafeed-1", "job-1", null, null), buildJob("job-1", TIME_FIELD, null));
    }

    private Exception createFactoryFailure(StubRunner runner, DatafeedConfig datafeed, Job job) {
        AtomicReference<DataExtractorFactory> onResponse = new AtomicReference<>();
        AtomicReference<Exception> onFailure = new AtomicReference<>();
        EsqlDataExtractorFactory.create(
            runner,
            client,
            datafeed,
            job,
            timingStatsReporter,
            null,
            null,
            ActionListener.wrap(onResponse::set, onFailure::set)
        );
        assertThat(onResponse.get(), nullValue());
        assertThat(onFailure.get(), notNullValue());
        return onFailure.get();
    }

    private static final List<String> DESCRIBE_COLUMNS = List.of("name", "type", "role", "field", "origin", "interval");

    private static List<Object> row(String name, String type, String role, String field, String origin, String interval) {
        return Arrays.asList(name, type, role, field, origin, interval);
    }

    /** A response without rows and without DESCRIBE columns, as ES|QL returns it when every source was skipped. */
    private static EsqlQueryResponse describeResponse(List<EsqlClusterInfo> clusters) {
        EsqlResponse response = mock(EsqlResponse.class);
        doReturn(List.of()).when(response).columns();
        when(response.rows()).thenReturn(List.of());
        doReturn(clusters).when(response).clusters();
        EsqlQueryResponse queryResponse = mock(EsqlQueryResponse.class);
        when(queryResponse.response()).thenReturn(response);
        return queryResponse;
    }

    @SafeVarargs
    @SuppressWarnings({ "unchecked", "varargs" })
    private static EsqlQueryResponse describeResponse(List<Object>... rows) {
        EsqlResponse response = mock(EsqlResponse.class);
        List<ColumnInfo> header = new ArrayList<>();
        for (String name : DESCRIBE_COLUMNS) {
            ColumnInfo column = mock(ColumnInfo.class);
            when(column.name()).thenReturn(name);
            header.add(column);
        }
        doReturn(header).when(response).columns();
        when(response.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) Arrays.asList(rows));
        EsqlQueryResponse queryResponse = mock(EsqlQueryResponse.class);
        when(queryResponse.response()).thenReturn(response);
        return queryResponse;
    }

    /** Answers every query with a canned DESCRIBE response or failure and records what was asked. */
    private static final class StubRunner implements EsqlQueryRunner {
        private final EsqlQueryResponse response;
        private final Exception failure;
        final List<String> queries = new ArrayList<>();
        Map<String, String> headers;
        String projectRouting;
        List<EsqlQueryParam> params;

        StubRunner(EsqlQueryResponse response) {
            this.response = response;
            this.failure = null;
        }

        StubRunner(Exception failure) {
            this.response = null;
            this.failure = failure;
        }

        @Override
        public void executeAsync(
            Client client,
            String query,
            QueryBuilder filter,
            Map<String, String> headers,
            String projectRouting,
            List<EsqlQueryParam> params,
            ExecutionMetadata executionMetadata,
            ActionListener<EsqlQueryResponse> listener
        ) {
            queries.add(query);
            this.headers = headers;
            this.projectRouting = projectRouting;
            this.params = params;
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse(response);
            }
        }
    }

    private static Job buildJob(String jobId, String timeField, String summaryCountFieldName) {
        Detector.Builder detector = new Detector.Builder("count", null);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Arrays.asList(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueDays(1));
        if (summaryCountFieldName != null) {
            analysisConfig.setSummaryCountFieldName(summaryCountFieldName);
        }
        Job.Builder builder = new Job.Builder(jobId);
        builder.setAnalysisConfig(analysisConfig);
        builder.setDataDescription(new DataDescription.Builder().setTimeField(timeField));
        return builder.build(new Date());
    }

    private static Job buildJobWithFields(String jobId, String fieldName, String byFieldName) {
        Detector.Builder detector = new Detector.Builder("mean", fieldName);
        detector.setByFieldName(byFieldName);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(List.of(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueMinutes(5));
        Job.Builder builder = new Job.Builder(jobId);
        builder.setAnalysisConfig(analysisConfig);
        builder.setDataDescription(new DataDescription.Builder().setTimeField(TIME_FIELD));
        return builder.build(new Date());
    }

    private static DatafeedConfig buildDatafeed(
        String datafeedId,
        String jobId,
        DelayedDataCheckConfig delayedDataCheckConfig,
        Map<String, String> headers
    ) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder(datafeedId, jobId);
        builder.setEsqlQuery(ESQL_QUERY);
        builder.setDelayedDataCheckConfig(delayedDataCheckConfig);
        if (headers != null) {
            builder.setHeaders(headers);
        }
        return builder.build();
    }

    private static DatafeedConfig buildDatafeedWithProjectRouting(String datafeedId, String jobId, String projectRouting) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder(datafeedId, jobId);
        builder.setEsqlQuery(ESQL_QUERY);
        builder.setProjectRouting(projectRouting);
        return builder.build();
    }
}
