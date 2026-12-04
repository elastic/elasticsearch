/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed;

import org.apache.logging.log4j.Level;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentElasticsearchExtension;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.action.util.QueryPage;
import org.elasticsearch.xpack.core.ml.action.FlushJobAction;
import org.elasticsearch.xpack.core.ml.action.GetBucketsAction;
import org.elasticsearch.xpack.core.ml.action.GetJobsStatsAction;
import org.elasticsearch.xpack.core.ml.action.PersistJobAction;
import org.elasticsearch.xpack.core.ml.action.PostDataAction;
import org.elasticsearch.xpack.core.ml.annotations.Annotation;
import org.elasticsearch.xpack.core.ml.annotations.AnnotationIndex;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.core.ml.job.process.autodetect.state.DataCounts;
import org.elasticsearch.xpack.core.ml.job.process.autodetect.state.TimingStats;
import org.elasticsearch.xpack.core.ml.job.results.Bucket;
import org.elasticsearch.xpack.core.ml.utils.ExceptionsHelper;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.core.security.user.InternalUsers;
import org.elasticsearch.xpack.ml.annotations.AnnotationPersister;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetector;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory.BucketWithMissingData;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlPayload;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlResult;
import org.elasticsearch.xpack.ml.datafeed.extractor.scroll.ScrollDataExtractorFactory;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;
import org.elasticsearch.xpack.ml.utils.persistence.ResultsPersisterService;
import org.elasticsearch.xpack.ml.utils.persistence.ResultsPersisterServiceTests;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.elasticsearch.xpack.ml.MachineLearning.DELAYED_DATA_CHECK_FREQ;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DatafeedJobTests extends ESTestCase {

    private static final String jobId = "_job_id";

    private static final long DELAYED_DATA_WINDOW = TimeValue.timeValueMinutes(15).millis();
    private static final long DELAYED_DATA_FREQ = TimeValue.timeValueMinutes(2).millis();
    private static final long DELAYED_DATA_FREQ_HALF = TimeValue.timeValueMinutes(1).millis();
    private static final long HOUR_MS = TimeValue.timeValueHours(1).millis();
    private static final LongUnaryOperator BUCKET_STAMPED = recordMs -> recordMs + HOUR_MS - 1;
    private static final long MINUTE_MS = TimeValue.timeValueMinutes(1).millis();
    // 1972-09-27T00:00:00Z: about 1.44 million one-minute buckets after records near the epoch.
    private static final long SPARSE_NOW = TimeValue.timeValueDays(1000).millis();

    private AnomalyDetectionAuditor auditor;
    private DataExtractorFactory dataExtractorFactory;
    private DataExtractor dataExtractor;
    private DatafeedTimingStatsReporter timingStatsReporter;
    private Client client;
    private ResultsPersisterService resultsPersisterService;
    private DelayedDataDetector delayedDataDetector;
    private DataDescription.Builder dataDescription;
    private ActionFuture<PostDataAction.Response> postDataFuture;
    private ActionFuture<FlushJobAction.Response> flushJobFuture;
    private ArgumentCaptor<FlushJobAction.Request> flushJobRequests;
    private FlushJobAction.Response flushJobResponse;
    private String annotationDocId;

    private long currentTime;
    private LongUnaryOperator lastEndTimeForRecord;
    private boolean skipLongEmptyGaps;
    private long bucketSpanMs;
    private long latencyMs;

    @Before
    @SuppressWarnings("unchecked")
    public void setup() throws Exception {
        auditor = mock(AnomalyDetectionAuditor.class);
        dataExtractorFactory = mock(DataExtractorFactory.class);
        dataExtractor = mock(DataExtractor.class);
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);
        timingStatsReporter = mock(DatafeedTimingStatsReporter.class);
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        resultsPersisterService = ResultsPersisterServiceTests.buildResultsPersisterService(
            new OriginSettingClient(client, ClientHelper.ML_ORIGIN)
        );
        dataDescription = new DataDescription.Builder();
        postDataFuture = mock(ActionFuture.class);
        flushJobFuture = mock(ActionFuture.class);
        annotationDocId = "AnnotationDocId";
        flushJobResponse = new FlushJobAction.Response(true, Instant.now());
        delayedDataDetector = mock(DelayedDataDetector.class);
        when(delayedDataDetector.getWindow()).thenReturn(DELAYED_DATA_WINDOW);
        currentTime = 0;
        lastEndTimeForRecord = LongUnaryOperator.identity();
        skipLongEmptyGaps = false;
        bucketSpanMs = HOUR_MS;
        latencyMs = 0;
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        byte[] contentBytes = "content".getBytes(StandardCharsets.UTF_8);
        InputStream inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        );
        DataCounts dataCounts = new DataCounts(
            jobId,
            1,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            new Date(0),
            new Date(0),
            new Date(0),
            new Date(0),
            new Date(0),
            Instant.now()
        );

        PostDataAction.Request expectedRequest = new PostDataAction.Request(jobId);
        expectedRequest.setDataDescription(dataDescription.build());
        expectedRequest.setContent(new BytesArray(contentBytes), XContentType.JSON);
        when(client.execute(same(PostDataAction.INSTANCE), eq(expectedRequest))).thenReturn(postDataFuture);
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(dataCounts));

        flushJobRequests = ArgumentCaptor.forClass(FlushJobAction.Request.class);
        when(flushJobFuture.actionGet()).thenReturn(flushJobResponse);
        when(client.execute(same(FlushJobAction.INSTANCE), flushJobRequests.capture())).thenReturn(flushJobFuture);

        doAnswer(withResponse(new BulkResponse(new BulkItemResponse[] { bulkItemSuccess(annotationDocId) }, 0L))).when(client)
            .execute(eq(TransportBulkAction.TYPE), any(), any());
    }

    public void testLookBackRunWithEndTime() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(dataExtractorFactory).newExtractor(0L, 1000L);
        FlushJobAction.Request flushRequest = new FlushJobAction.Request(jobId);
        flushRequest.setCalcInterim(true);
        flushRequest.setRefreshRequired(false);
        verify(client).execute(same(FlushJobAction.INSTANCE), eq(flushRequest));
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
    }

    public void testSetIsolated() throws Exception {
        currentTime = 2000L;
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        datafeedJob.isolate();
        assertNull(datafeedJob.runLookBack(0L, null));

        verify(dataExtractorFactory).newExtractor(0L, 1500L);
        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
    }

    public void testStopAfterExtractionShouldRetainCursorForNextWindow() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        doAnswer(invocation -> {
            DataExtractor.Result result = new DataExtractor.DataResult(new SearchInterval(0L, 1000L), Optional.empty(), List.of());
            datafeedJob.stop();
            return result;
        }).when(dataExtractor).next();

        expectThrows(DatafeedJob.EmptyDataCountException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        verify(dataExtractor).cancel();
        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
        assertNull(datafeedJob.lastEndTimeMs());

        currentTime = 3000L;
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);

        ArgumentCaptor<Long> startTimeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(dataExtractorFactory, times(2)).newExtractor(startTimeCaptor.capture(), anyLong());
        assertThat(startTimeCaptor.getAllValues(), equalTo(List.of(0L, 0L)));
    }

    public void testIsolateDuringActiveExtractionCancelsExtractorExactlyOnce() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        doAnswer(invocation -> {
            datafeedJob.isolate();
            return new DataExtractor.DataResult(new SearchInterval(0L, 1000L), Optional.empty(), List.of());
        }).when(dataExtractor).next();

        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(dataExtractor, times(1)).cancel();
        verify(dataExtractor, times(1)).next();
        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
    }

    public void testTaskCancelledWhileRunningShouldRaiseExtractionProblem() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        when(dataExtractor.isCancelled()).thenReturn(false);
        doThrow(new TaskCancelledException("cancelled")).when(dataExtractor).next();

        expectThrows(DatafeedJob.ExtractionProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
        assertNull(datafeedJob.lastEndTimeMs());
    }

    public void testCancellationExceptionWhileRunningShouldRaiseExtractionProblem() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        when(dataExtractor.isCancelled()).thenReturn(false);
        doThrow(new CancellationException()).when(dataExtractor).next();

        expectThrows(DatafeedJob.ExtractionProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
        assertNull(datafeedJob.lastEndTimeMs());
    }

    public void testStopBeforeExtractorThrowsShouldReturnQuietly() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        doAnswer(invocation -> {
            datafeedJob.stop();
            throw new TaskCancelledException("cancelled");
        }).when(dataExtractor).next();

        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(dataExtractor).cancel();
        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
    }

    public void testLookBackRunWithNoEndTime() throws Exception {
        currentTime = 2000L;
        long frequencyMs = 1000;
        long queryDelayMs = 500;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, -1, -1, randomBoolean());
        long next = datafeedJob.runLookBack(0L, null);
        assertEquals(2000 + frequencyMs + queryDelayMs + 100, next);

        verify(dataExtractorFactory).newExtractor(0L, 1500L);
        FlushJobAction.Request flushRequest = new FlushJobAction.Request(jobId);
        flushRequest.setCalcInterim(true);
        flushRequest.setRefreshRequired(false);
        verify(client).execute(same(FlushJobAction.INSTANCE), eq(flushRequest));
        verify(client).execute(same(PersistJobAction.INSTANCE), eq(new PersistJobAction.Request(jobId)));
    }

    public void testLookBackRunWithStartTimeEarlierThanResumePoint() throws Exception {
        currentTime = 10000L;
        long latestFinalBucketEndTimeMs = -1;
        long latestRecordTimeMs = -1;
        if (randomBoolean()) {
            latestFinalBucketEndTimeMs = 5000;
        } else {
            latestRecordTimeMs = 5000;
        }

        long frequencyMs = 1000;
        long queryDelayMs = 500;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, latestFinalBucketEndTimeMs, latestRecordTimeMs, true);
        long next = datafeedJob.runLookBack(0L, null);
        assertEquals(10000 + frequencyMs + queryDelayMs + 100, next);

        verify(dataExtractorFactory).newExtractor(5000 + 1L, currentTime - queryDelayMs);
        assertThat(flushJobRequests.getAllValues().size(), equalTo(1));
        FlushJobAction.Request flushRequest = new FlushJobAction.Request(jobId);
        flushRequest.setCalcInterim(true);
        flushRequest.setRefreshRequired(false);
        verify(client).execute(same(FlushJobAction.INSTANCE), eq(flushRequest));
        verify(client).execute(same(PersistJobAction.INSTANCE), eq(new PersistJobAction.Request(jobId)));
    }

    public void testContinueFromNow() throws Exception {
        // We need to return empty counts so that the lookback doesn't update the last end time
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(new DataCounts(jobId)));

        currentTime = 9999L;
        long latestFinalBucketEndTimeMs = 5000;
        long latestRecordTimeMs = 5000;

        FlushJobAction.Response skipTimeResponse = new FlushJobAction.Response(true, Instant.ofEpochMilli(10000L));
        when(flushJobFuture.actionGet()).thenReturn(skipTimeResponse);

        long frequencyMs = 1000;
        long queryDelayMs = 500;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, latestFinalBucketEndTimeMs, latestRecordTimeMs, true);
        datafeedJob.runLookBack(currentTime, null);

        // advance time
        currentTime = 12000L;

        expectThrows(DatafeedJob.EmptyDataCountException.class, () -> datafeedJob.runRealtime());

        verify(dataExtractorFactory, times(1)).newExtractor(10000L, 11000L);
        List<FlushJobAction.Request> capturedFlushJobRequests = flushJobRequests.getAllValues();
        assertThat(capturedFlushJobRequests.size(), equalTo(2));
        assertThat(capturedFlushJobRequests.get(0).getCalcInterim(), is(false));
        assertThat(capturedFlushJobRequests.get(0).getSkipTime(), equalTo("9999"));
        assertThat(capturedFlushJobRequests.get(1).getCalcInterim(), is(true));
        assertThat(capturedFlushJobRequests.get(1).getSkipTime(), is(nullValue()));
        assertThat(capturedFlushJobRequests.get(1).getAdvanceTime(), equalTo("11000"));
        Mockito.verifyNoMoreInteractions(dataExtractorFactory);
    }

    public void testRealtimeRun() throws Exception {
        flushJobResponse = new FlushJobAction.Response(true, Instant.ofEpochMilli(2000));
        Bucket bucket = mock(Bucket.class);
        when(bucket.getTimestamp()).thenReturn(new Date(2000));
        when(bucket.getEpoch()).thenReturn(2L);
        when(bucket.getBucketSpan()).thenReturn(4L);
        when(flushJobFuture.actionGet()).thenReturn(flushJobResponse);
        when(client.execute(same(FlushJobAction.INSTANCE), flushJobRequests.capture())).thenReturn(flushJobFuture);
        when(delayedDataDetector.detectMissingData(2000)).thenReturn(
            Collections.singletonList(BucketWithMissingData.fromMissingAndBucket(10, bucket))
        );
        currentTime = DELAYED_DATA_FREQ_HALF;
        long frequencyMs = 100;
        long queryDelayMs = 1000;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, 1000, -1, false, DELAYED_DATA_FREQ);
        long next = datafeedJob.runRealtime();
        assertEquals(currentTime + frequencyMs + 100, next);

        verify(dataExtractorFactory).newExtractor(1000L + 1L, currentTime - queryDelayMs);
        FlushJobAction.Request flushRequest = new FlushJobAction.Request(jobId);
        flushRequest.setCalcInterim(true);
        flushRequest.setAdvanceTime("59000");
        flushRequest.setWaitForNormalization(false);
        flushRequest.setRefreshRequired(false);
        verify(client).execute(same(FlushJobAction.INSTANCE), eq(flushRequest));
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());

        // Execute a second valid time, but do so in a smaller window than the interval
        currentTime = currentTime + DELAYED_DATA_FREQ_HALF - 1;
        byte[] contentBytes = "content".getBytes(StandardCharsets.UTF_8);
        InputStream inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        );
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);
        datafeedJob.runRealtime();

        // Execute a third time, but this time make sure we exceed the data check interval, but keep the delayedDataDetector response
        // the same
        currentTime = currentTime + DELAYED_DATA_FREQ_HALF;
        inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        );
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);
        datafeedJob.runRealtime();

        String msg = Messages.getMessage(
            Messages.JOB_AUDIT_DATAFEED_MISSING_DATA,
            10,
            XContentElasticsearchExtension.DEFAULT_FORMATTER.format(Instant.ofEpochMilli(2000))
        );

        long annotationCreateTime = currentTime;
        {  // What we expect the created annotation to be indexed as
            Annotation expectedAnnotation = new Annotation.Builder().setAnnotation(msg)
                .setCreateTime(new Date(annotationCreateTime))
                .setCreateUsername(InternalUsers.XPACK_USER.principal())
                .setTimestamp(bucket.getTimestamp())
                .setEndTimestamp(new Date((bucket.getEpoch() + bucket.getBucketSpan()) * 1000))
                .setJobId(jobId)
                .setModifiedTime(new Date(annotationCreateTime))
                .setModifiedUsername(InternalUsers.XPACK_USER.principal())
                .setType(Annotation.Type.ANNOTATION)
                .setEvent(Annotation.Event.DELAYED_DATA)
                .build();
            BytesReference expectedSource = BytesReference.bytes(
                expectedAnnotation.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)
            );

            ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
            verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkRequestArgumentCaptor.capture(), any());
            BulkRequest bulkRequest = bulkRequestArgumentCaptor.getValue();
            assertThat(bulkRequest.requests(), hasSize(1));
            IndexRequest indexRequest = (IndexRequest) bulkRequest.requests().get(0);
            assertThat(indexRequest.index(), equalTo(AnnotationIndex.WRITE_ALIAS_NAME));
            assertThat(indexRequest.id(), nullValue());
            assertThat(indexRequest.source().utf8ToString(), equalTo(expectedSource.utf8ToString()));
            assertThat(indexRequest.opType(), equalTo(DocWriteRequest.OpType.INDEX));
        }

        // Execute a fourth time, this time we return a new delayedDataDetector response to verify annotation gets updated
        Bucket bucket2 = mock(Bucket.class);
        when(bucket2.getTimestamp()).thenReturn(new Date(6000));
        when(bucket2.getEpoch()).thenReturn(6L);
        when(bucket2.getBucketSpan()).thenReturn(4L);
        when(delayedDataDetector.detectMissingData(2000)).thenReturn(
            Arrays.asList(BucketWithMissingData.fromMissingAndBucket(10, bucket), BucketWithMissingData.fromMissingAndBucket(5, bucket2))
        );
        currentTime = currentTime + DELAYED_DATA_WINDOW + 1;
        inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        );
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);
        datafeedJob.runRealtime();

        msg = Messages.getMessage(
            Messages.JOB_AUDIT_DATAFEED_MISSING_DATA,
            15,
            XContentElasticsearchExtension.DEFAULT_FORMATTER.format(Instant.ofEpochMilli(6000))
        );

        long annotationUpdateTime = currentTime;
        {  // What we expect the updated annotation to be indexed as
            Annotation expectedUpdatedAnnotation = new Annotation.Builder().setAnnotation(msg)
                .setCreateTime(new Date(annotationCreateTime))
                .setCreateUsername(InternalUsers.XPACK_USER.principal())
                .setTimestamp(bucket.getTimestamp())
                .setEndTimestamp(new Date((bucket2.getEpoch() + bucket2.getBucketSpan()) * 1000))
                .setJobId(jobId)
                .setModifiedTime(new Date(annotationUpdateTime))
                .setModifiedUsername(InternalUsers.XPACK_USER.principal())
                .setType(Annotation.Type.ANNOTATION)
                .setEvent(Annotation.Event.DELAYED_DATA)
                .build();
            BytesReference expectedSource = BytesReference.bytes(
                expectedUpdatedAnnotation.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)
            );

            ArgumentCaptor<BulkRequest> bulkRequestArgumentCaptor = ArgumentCaptor.forClass(BulkRequest.class);
            verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkRequestArgumentCaptor.capture(), any());
            BulkRequest bulkRequest = bulkRequestArgumentCaptor.getValue();
            assertThat(bulkRequest.requests(), hasSize(1));
            IndexRequest indexRequest = (IndexRequest) bulkRequest.requests().get(0);
            assertThat(indexRequest.index(), equalTo(AnnotationIndex.WRITE_ALIAS_NAME));
            assertThat(indexRequest.id(), equalTo(annotationDocId));
            assertThat(indexRequest.source(), equalBytes(expectedSource));
            assertThat(indexRequest.opType(), equalTo(DocWriteRequest.OpType.INDEX));
        }

        // Execute a fifth time, no changes should occur as annotation is the same
        currentTime = currentTime + DELAYED_DATA_WINDOW + 1;
        inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        );
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);
        datafeedJob.runRealtime();

        // We should not get 3 index requests for the annotations
        verify(client, atMost(2)).index(any());
    }

    public void testEmptyDataCountGivenlookback() {
        when(dataExtractor.hasNext()).thenReturn(false);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        expectThrows(DatafeedJob.EmptyDataCountException.class, () -> datafeedJob.runLookBack(0L, 1000L));
        verify(client, times(1)).execute(same(FlushJobAction.INSTANCE), any());
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
        assertThat(flushJobRequests.getValue().getAdvanceTime(), is(nullValue()));
    }

    public void testExtractionProblemWhenProjectRoutingMatchesNoProjectShouldIncludeActionableMessage() throws Exception {
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenThrow(new NoMatchingProjectException("_alias:missing-*"));

        DatafeedJob datafeedJob = createDatafeedJob(
            1000,
            500,
            -1,
            -1,
            randomBoolean(),
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime)),
            "my-datafeed",
            "_alias:missing-*"
        );
        DatafeedJob.ExtractionProblemException extractionProblem = expectThrows(
            DatafeedJob.ExtractionProblemException.class,
            () -> datafeedJob.runLookBack(0L, 1000L)
        );
        assertThat(extractionProblem.getCause().getMessage(), containsString("my-datafeed"));
        assertThat(extractionProblem.getCause().getMessage(), containsString("_alias:missing-*"));
        assertThat(extractionProblem.getCause().getMessage(), containsString("matched no linked projects at run time"));
    }

    public void testExtractionProblem() throws Exception {
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenThrow(new IOException());

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        expectThrows(DatafeedJob.ExtractionProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        currentTime = 3001;
        expectThrows(DatafeedJob.ExtractionProblemException.class, datafeedJob::runRealtime);

        ArgumentCaptor<Long> startTimeCaptor = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> endTimeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(dataExtractorFactory, times(2)).newExtractor(startTimeCaptor.capture(), endTimeCaptor.capture());
        assertEquals(0L, startTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(0L, startTimeCaptor.getAllValues().get(1).longValue());
        assertEquals(1000L, endTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(2000L, endTimeCaptor.getAllValues().get(1).longValue());
        assertThat(flushJobRequests.getAllValues().isEmpty(), is(true));
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
    }

    public void testSkippedClustersStatsUpdatedOnExtractionFailure() throws Exception {
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenThrow(new ResourceNotFoundException("remote cluster skipped"));
        List<LinkedClusterState> skippedStates = List.of(new LinkedClusterState("remote1", LinkedClusterState.Status.SKIPPED, null, 10));
        when(dataExtractor.getLinkedClusterStates()).thenReturn(skippedStates);

        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));
        DatafeedJob datafeedJob = createDatafeedJob(
            1000,
            500,
            -1,
            -1,
            randomBoolean(),
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            stats
        );

        expectThrows(DatafeedJob.ExtractionProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));
        assertThat(stats.getSkippedClusters(), equalTo(1));
    }

    public void testCloudCredentialFailureShouldAuditOncePerFailureEpisode() throws Exception {
        currentTime = 3001;
        ElasticsearchSecurityException securityFailure = new ElasticsearchSecurityException("invalid key", RestStatus.UNAUTHORIZED);
        IOException extractionFailure = new IOException(securityFailure);
        when(dataExtractor.hasNext()).thenReturn(true, true);
        doThrow(extractionFailure).doThrow(extractionFailure).when(dataExtractor).next();

        DatafeedJob datafeedJob = createDatafeedJob(
            1000,
            500,
            -1,
            -1,
            false,
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime)),
            "key-abc"
        );
        ProblemTracker problemTracker = new ProblemTracker(auditor, jobId, datafeedJob.numberOfSearchesIn24Hours());
        String enrichedMessage = Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_CPS_KEY_RUNTIME_FAILURE, "key-abc");

        DatafeedJob.ExtractionProblemException firstFailure = expectThrows(
            DatafeedJob.ExtractionProblemException.class,
            datafeedJob::runRealtime
        );
        problemTracker.reportExtractionProblem(firstFailure);
        currentTime = 6001;
        DatafeedJob.ExtractionProblemException secondFailure = expectThrows(
            DatafeedJob.ExtractionProblemException.class,
            datafeedJob::runRealtime
        );
        problemTracker.reportExtractionProblem(secondFailure);
        problemTracker.finishReport();

        verify(auditor, times(1)).error(
            eq(jobId),
            eq(Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_DATA_EXTRACTION_ERROR, enrichedMessage))
        );
    }

    public void testCloudCredentialFailureShouldReAuditAfterSuccessfulExtraction() throws Exception {
        currentTime = 3001;
        ElasticsearchSecurityException securityFailure = new ElasticsearchSecurityException("invalid key", RestStatus.UNAUTHORIZED);
        IOException extractionFailure = new IOException(securityFailure);
        byte[] contentBytes = "content".getBytes(StandardCharsets.UTF_8);
        InputStream inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.hasNext()).thenReturn(true, true, false, true);
        doThrow(extractionFailure).doAnswer(
            invocation -> new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), List.of())
        ).doThrow(extractionFailure).when(dataExtractor).next();

        DatafeedJob datafeedJob = createDatafeedJob(
            1000,
            500,
            -1,
            -1,
            false,
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime)),
            "key-abc"
        );
        ProblemTracker problemTracker = new ProblemTracker(auditor, jobId, datafeedJob.numberOfSearchesIn24Hours());
        String enrichedMessage = Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_CPS_KEY_RUNTIME_FAILURE, "key-abc");

        DatafeedJob.ExtractionProblemException firstFailure = expectThrows(
            DatafeedJob.ExtractionProblemException.class,
            datafeedJob::runRealtime
        );
        problemTracker.reportExtractionProblem(firstFailure);
        problemTracker.finishReport();
        currentTime = 6001;
        datafeedJob.runRealtime();
        problemTracker.reportNonEmptyDataCount();
        problemTracker.finishReport();
        currentTime = 9001;
        DatafeedJob.ExtractionProblemException secondFailure = expectThrows(
            DatafeedJob.ExtractionProblemException.class,
            datafeedJob::runRealtime
        );
        problemTracker.reportExtractionProblem(secondFailure);
        problemTracker.finishReport();

        verify(auditor, times(2)).error(
            eq(jobId),
            eq(Messages.getMessage(Messages.JOB_AUDIT_DATAFEED_DATA_EXTRACTION_ERROR, enrichedMessage))
        );
    }

    public void testPostAnalysisProblem() {
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(client.execute(same(FlushJobAction.INSTANCE), any())).thenReturn(flushJobFuture);
        when(client.execute(same(PostDataAction.INSTANCE), any())).thenThrow(new RuntimeException());

        when(dataExtractor.getEndTime()).thenReturn(1000L);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        DatafeedJob.AnalysisProblemException analysisProblemException = expectThrows(
            DatafeedJob.AnalysisProblemException.class,
            () -> datafeedJob.runLookBack(0L, 1000L)
        );
        assertThat(analysisProblemException.shouldStop, is(false));

        currentTime = 3001;
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);

        ArgumentCaptor<Long> startTimeCaptor = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> endTimeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(dataExtractorFactory, times(2)).newExtractor(startTimeCaptor.capture(), endTimeCaptor.capture());
        assertEquals(0L, startTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(1000L, startTimeCaptor.getAllValues().get(1).longValue());
        assertEquals(1000L, endTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(2000L, endTimeCaptor.getAllValues().get(1).longValue());
        verify(client, times(1)).execute(same(FlushJobAction.INSTANCE), any());
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
    }

    public void testPostAnalysisProblemIsConflict() {
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(client.execute(same(FlushJobAction.INSTANCE), any())).thenReturn(flushJobFuture);
        when(client.execute(same(PostDataAction.INSTANCE), any())).thenThrow(ExceptionsHelper.conflictStatusException("conflict"));

        when(dataExtractor.getEndTime()).thenReturn(1000L);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        DatafeedJob.AnalysisProblemException analysisProblemException = expectThrows(
            DatafeedJob.AnalysisProblemException.class,
            () -> datafeedJob.runLookBack(0L, 1000L)
        );
        assertThat(analysisProblemException.shouldStop, is(true));

        currentTime = 3001;
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);

        ArgumentCaptor<Long> startTimeCaptor = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<Long> endTimeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(dataExtractorFactory, times(2)).newExtractor(startTimeCaptor.capture(), endTimeCaptor.capture());
        assertEquals(0L, startTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(1000L, startTimeCaptor.getAllValues().get(1).longValue());
        assertEquals(1000L, endTimeCaptor.getAllValues().get(0).longValue());
        assertEquals(2000L, endTimeCaptor.getAllValues().get(1).longValue());
        verify(client, times(1)).execute(same(FlushJobAction.INSTANCE), any());
        verify(client, never()).execute(same(PersistJobAction.INSTANCE), any());
    }

    public void testEsqlBucketStampedLookBackFromResumePointShouldStartAtNextBucket() throws Exception {
        currentTime = 20 * HOUR_MS;
        lastEndTimeForRecord = BUCKET_STAMPED;

        // The bucket-start record 06:00 means the whole 06:00 bucket was posted.
        createDatafeedJob(1000, 500, -1, 6 * HOUR_MS, true).runLookBack(0L, null);

        verify(dataExtractorFactory).newExtractor(7 * HOUR_MS, currentTime - 500);
    }

    public void testEsqlRawLookBackFromResumePointShouldStartRightAfterLatestRow() throws Exception {
        currentTime = 20 * HOUR_MS;
        long rawRecord = 8 * HOUR_MS + TimeValue.timeValueMinutes(30).millis();

        createDatafeedJob(1000, 500, -1, rawRecord, true).runLookBack(0L, null);

        verify(dataExtractorFactory).newExtractor(rawRecord + 1, currentTime - 500);
    }

    public void testEsqlBucketStampedRealtimeFromResumePointShouldStartAtNextBucket() throws Exception {
        currentTime = 20 * HOUR_MS;
        lastEndTimeForRecord = BUCKET_STAMPED;

        createDatafeedJob(1000, 500, -1, 6 * HOUR_MS, true).runRealtime();

        verify(dataExtractorFactory).newExtractor(7 * HOUR_MS, (currentTime - 500) / 1000 * 1000);
    }

    public void testEsqlRawRealtimeFromResumePointShouldStartRightAfterLatestRow() throws Exception {
        currentTime = 20 * HOUR_MS;
        long rawRecord = 8 * HOUR_MS + TimeValue.timeValueMinutes(30).millis();

        createDatafeedJob(1000, 500, -1, rawRecord, true).runRealtime();

        verify(dataExtractorFactory).newExtractor(rawRecord + 1, (currentTime - 500) / 1000 * 1000);
    }

    public void testEsqlLookBackWithEmptyWindowShouldAdvanceLastEndTimeToExtractorEnd() throws Exception {
        currentTime = 20 * HOUR_MS;
        when(dataExtractor.hasNext()).thenReturn(false);
        // The extractor stopped at 10:00 because the requested end 10:30 lies inside the next, still open, bucket.
        when(dataExtractor.getEndTime()).thenReturn(10 * HOUR_MS);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, true);
        long requestedEnd = 10 * HOUR_MS + TimeValue.timeValueMinutes(30).millis();
        expectThrows(DatafeedJob.EmptyDataCountException.class, () -> datafeedJob.runLookBack(0L, requestedEnd));
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(10 * HOUR_MS - 1));

        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);
        verify(dataExtractorFactory).newExtractor(10 * HOUR_MS, (currentTime - 500) / 1000 * 1000);
    }

    public void testEsqlRealtimeAfterLookBackShouldContinueAtLookBackWindowEnd() throws Exception {
        long queryDelayMs = 500;
        long resumeEnd = 7 * HOUR_MS - 1;
        currentTime = 20 * HOUR_MS;
        long lookBackEnd = currentTime - queryDelayMs;
        // The lookback posts nothing, so only the window end can move lastEndTimeMs.
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(new DataCounts(jobId)));
        when(dataExtractor.getEndTime()).thenReturn(lookBackEnd);

        DatafeedJob datafeedJob = createDatafeedJob(1000, queryDelayMs, -1, resumeEnd, true);
        // An empty window is reported after lastEndTimeMs has advanced.
        expectThrows(DatafeedJob.EmptyDataCountException.class, () -> datafeedJob.runLookBack(0L, null));
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(lookBackEnd - 1));

        currentTime = 21 * HOUR_MS;
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);

        verify(dataExtractorFactory).newExtractor(7 * HOUR_MS, lookBackEnd);
        verify(dataExtractorFactory).newExtractor(lookBackEnd, (currentTime - queryDelayMs) / 1000 * 1000);
    }

    public void testEsqlLookBackPostingRawRowsShouldNotMoveLastEndTimeBeforeWindowEnd() throws Exception {
        long queryDelayMs = 500;
        currentTime = 20 * HOUR_MS;
        long lookBackEnd = currentTime - queryDelayMs;
        long postedRow = 9 * HOUR_MS + TimeValue.timeValueMinutes(14).millis();
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(postedRow)));
        when(dataExtractor.getEndTime()).thenReturn(lookBackEnd);

        DatafeedJob datafeedJob = createDatafeedJob(1000, queryDelayMs, -1, 6 * HOUR_MS, true);
        datafeedJob.runLookBack(0L, null);

        // The latest posted row only sets lastEndTimeMs transiently; the completed window then moves it to the window end.
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(lookBackEnd - 1));
    }

    public void testEsqlBucketStampedRunFailingAfterFirstBatchShouldResumeAtNextBucket() throws Exception {
        currentTime = 20 * HOUR_MS;
        lastEndTimeForRecord = BUCKET_STAMPED;

        DatafeedJob datafeedJob = createDatafeedJobFailingAfterBatchWithRecord(3 * HOUR_MS);

        // Bucket 03:00 was posted in full, so reading it again would double its count.
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(4 * HOUR_MS - 1));
        when(dataExtractor.hasNext()).thenReturn(false);
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);
        verify(dataExtractorFactory).newExtractor(eq(4 * HOUR_MS), anyLong());
    }

    public void testEsqlRawRunFailingAfterFirstBatchShouldResumeRightAfterLatestRow() throws Exception {
        currentTime = 20 * HOUR_MS;
        lastEndTimeForRecord = LongUnaryOperator.identity();
        long latestRow = 3 * HOUR_MS + TimeValue.timeValueMinutes(14).millis();

        DatafeedJob datafeedJob = createDatafeedJobFailingAfterBatchWithRecord(latestRow);

        assertThat(datafeedJob.lastEndTimeMs(), equalTo(latestRow));
        when(dataExtractor.hasNext()).thenReturn(false);
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);
        verify(dataExtractorFactory).newExtractor(eq(latestRow + 1), anyLong());
    }

    public void testEsqlBucketStampedDatafeedWithoutLatestRecordShouldNotSetLastEndTime() {
        lastEndTimeForRecord = BUCKET_STAMPED;

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);

        assertThat(datafeedJob.lastEndTimeMs(), nullValue());
    }

    public void testEsqlTruncatedChunkShouldAuditWarningAndAdvancePastInterval() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(1000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        try (var mockLog = MockLog.capture(DatafeedJob.class)) {
            mockLog.addExpectation(
                new MockLog.PatternSeenEventExpectation(
                    "truncated chunk logged at WARN",
                    DatafeedJob.class.getCanonicalName(),
                    Level.WARN,
                    ".*\\[" + jobId + "\\].*reached its row limit.*"
                )
            );
            datafeedJob.runLookBack(0L, 1000L);
            mockLog.assertAllExpectationsMatched();
        }

        String expectedMessage = "Within [1970-01-01T00:00:00.100Z, 1970-01-01T00:00:00.200Z) at least one ES|QL datafeed chunk "
            + "reached its row limit of "
            + EsqlDataExtractor.INJECTED_ROW_LIMIT
            + " rows. The datafeed stopped splitting the window, so rows beyond the limit were not retrieved. "
            + "To avoid this in later windows, recreate the datafeed with a different query. "
            + "Add a WHERE filter to reduce the rows per chunk. "
            + "If the query groups by fields other than the time bucket, reduce the number of BY fields. "
            + "If the query returns raw rows, aggregate them with STATS grouped by a BUCKET of the time field.";
        verify(auditor).warning(jobId, expectedMessage);
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(999L));
    }

    public void testEsqlTruncatedChunkWithFlushFailureShouldNotAudit() {
        when(dataExtractor.getEndTime()).thenReturn(1000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));
        when(flushJobFuture.actionGet()).thenThrow(new RuntimeException("flush failed"));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        expectThrows(DatafeedJob.AnalysisProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        verify(auditor, never()).warning(any(), any());
    }

    public void testEsqlTruncatedChunkWithPostFailureShouldNotAudit() {
        when(dataExtractor.getEndTime()).thenReturn(1000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));
        when(postDataFuture.actionGet()).thenThrow(new RuntimeException("post failed"));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        expectThrows(DatafeedJob.AnalysisProblemException.class, () -> datafeedJob.runLookBack(0L, 1000L));

        verify(auditor, never()).warning(any(), any());
    }

    public void testEsqlTruncatedChunkAbsentShouldNotAudit() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(1000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.empty());

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        datafeedJob.runLookBack(0L, 1000L);

        verify(auditor, never()).warning(any(), any());
    }

    public void testEsqlTruncatedChunkWithConsecutiveCyclesShouldAuditOncePerEpisode() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(2000L).thenReturn(4000L).thenReturn(6000L).thenReturn(8000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)))
            .thenReturn(Optional.of(new SearchInterval(300L, 400L)))
            .thenReturn(Optional.empty())
            .thenReturn(Optional.of(new SearchInterval(500L, 600L)));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        runRealtimeCycleAt(datafeedJob, 3000L);
        runRealtimeCycleAt(datafeedJob, 5000L);
        verify(auditor, times(1)).warning(any(), any());

        runRealtimeCycleAt(datafeedJob, 7000L);
        runRealtimeCycleAt(datafeedJob, 9000L);
        verify(auditor, times(2)).warning(any(), any());
        verify(dataExtractor, times(4)).getIncompleteSearchInterval();
    }

    public void testEsqlIncompleteChunkShouldNotAuditAgainWithinOneDay() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(2000L).thenReturn(4000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        runRealtimeCycleAt(datafeedJob, 3_600_000L);
        runRealtimeCycleAt(datafeedJob, 3_600_000L + TimeValue.timeValueHours(23).millis());

        verify(auditor, times(1)).warning(any(), any());
    }

    public void testEsqlIncompleteChunkShouldAuditAgainAfterOneDay() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(2000L).thenReturn(4000L);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        long start = 10_000_000L;
        runRealtimeCycleAt(datafeedJob, start);
        runRealtimeCycleAt(datafeedJob, start + TimeValue.timeValueHours(25).millis());

        verify(auditor, times(2)).warning(any(), any());
    }

    public void testEsqlTruncatedChunkWithIsolateDuringExtractionShouldNotAudit() throws Exception {
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        doAnswer(invocation -> {
            datafeedJob.isolate();
            return new DataExtractor.DataResult(new SearchInterval(0L, 1000L), Optional.empty(), List.of());
        }).when(dataExtractor).next();

        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(auditor, never()).warning(any(), any());
    }

    public void testEsqlTruncatedChunkWithCancelledExtractorShouldNotAudit() throws Exception {
        when(dataExtractor.getEndTime()).thenReturn(1000L);
        when(dataExtractor.isCancelled()).thenReturn(true);
        when(dataExtractor.getIncompleteSearchInterval()).thenReturn(Optional.of(new SearchInterval(100L, 200L)));

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false);
        datafeedJob.runLookBack(0L, 1000L);

        verify(auditor, never()).warning(any(), any());
    }

    public void testFlushAnalysisProblem() {
        when(client.execute(same(FlushJobAction.INSTANCE), any())).thenThrow(new RuntimeException());

        currentTime = 60000L;
        long frequencyMs = 100;
        long queryDelayMs = 1000;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, 1000, -1, randomBoolean());
        DatafeedJob.AnalysisProblemException analysisProblemException = expectThrows(
            DatafeedJob.AnalysisProblemException.class,
            () -> datafeedJob.runRealtime()
        );
        assertThat(analysisProblemException.shouldStop, is(false));
    }

    public void testFlushAnalysisProblemIsConflict() {
        when(client.execute(same(FlushJobAction.INSTANCE), any())).thenThrow(ExceptionsHelper.conflictStatusException("conflict"));

        currentTime = 60000L;
        long frequencyMs = 100;
        long queryDelayMs = 1000;
        DatafeedJob datafeedJob = createDatafeedJob(frequencyMs, queryDelayMs, 1000, -1, randomBoolean());
        DatafeedJob.AnalysisProblemException analysisProblemException = expectThrows(
            DatafeedJob.AnalysisProblemException.class,
            () -> datafeedJob.runRealtime()
        );
        assertThat(analysisProblemException.shouldStop, is(true));
    }

    public void testNonCcsDatafeedDoesNotTriggerScopeChange() throws Exception {
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, randomBoolean());
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(auditor, never()).warning(eq(jobId), argThat(msg -> msg.contains("scope changed")));
        verify(client, never()).execute(same(GetBucketsAction.INSTANCE), any());
    }

    public void testScopeChangeAnnotationAndAnomalyLookback() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));
        List<LinkedClusterState> withNewProject = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("new_project", LinkedClusterState.Status.AVAILABLE, null, 20)
        );

        // Establish baseline
        currentTime = 1_000_000L;
        stats.update(baseline);

        // Build up 11 consecutive presences spanning > 5 minutes
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withNewProject);
        }

        // The next cycle (12th) will confirm the scope change
        currentTime += 30_000;

        // Set up extractor to return withNewProject states
        resetExtractorForCcsTest(withNewProject);

        // Mock GetBucketsAction to return one elevated bucket
        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        Bucket elevatedBucket = mock(Bucket.class);
        when(elevatedBucket.getTimestamp()).thenReturn(new Date(currentTime - 10_000));
        GetBucketsAction.Response bucketsResponse = new GetBucketsAction.Response(
            new QueryPage<>(List.of(elevatedBucket), 1, Bucket.RESULTS_FIELD)
        );
        when(getBucketsFuture.actionGet()).thenReturn(bucketsResponse);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // Verify scope change annotation was persisted
        ArgumentCaptor<BulkRequest> bulkCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkCaptor.capture(), any());
        BulkRequest annotationBulk = bulkCaptor.getValue();
        assertThat(annotationBulk.requests(), hasSize(1));
        IndexRequest indexRequest = (IndexRequest) annotationBulk.requests().get(0);
        String annotationSource = indexRequest.source().utf8ToString();
        assertThat(annotationSource, containsString("search_scope_changed"));
        assertThat(annotationSource, containsString("new_project"));

        // Verify scope change warning was emitted
        ArgumentCaptor<String> warningCaptor = ArgumentCaptor.forClass(String.class);
        verify(auditor, times(2)).warning(eq(jobId), warningCaptor.capture());
        List<String> warnings = warningCaptor.getAllValues();
        assertThat(warnings.get(0), containsString("new_project"));
        assertThat(warnings.get(0), containsString("linked"));

        // Verify anomaly correlation warning was emitted
        assertThat(warnings.get(1), containsString("Elevated anomaly scores"));
        assertThat(warnings.get(1), containsString("1"));

        // Verify GetBucketsAction was called with correct parameters
        ArgumentCaptor<GetBucketsAction.Request> bucketsRequestCaptor = ArgumentCaptor.forClass(GetBucketsAction.Request.class);
        verify(client).execute(same(GetBucketsAction.INSTANCE), bucketsRequestCaptor.capture());
        GetBucketsAction.Request bucketsRequest = bucketsRequestCaptor.getValue();
        assertThat(bucketsRequest.getJobId(), equalTo(jobId));
        assertThat(bucketsRequest.isExcludeInterim(), is(true));
        assertThat(bucketsRequest.getAnomalyScore(), equalTo(75.0));
    }

    public void testScopeChangeWithTimeFieldConflictExcludesProjectBeforeRunLookBackReturns() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));
        List<LinkedClusterState> baseline = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));
        List<LinkedClusterState> withNewProject = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("new_project", LinkedClusterState.Status.AVAILABLE, null, 20)
        );

        currentTime = 1_000_000L;
        stats.update(baseline);
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withNewProject);
        }
        currentTime += 30_000;

        dataDescription.setTimeField("@timestamp");
        ScrollDataExtractorFactory scrollFactory = mock(ScrollDataExtractorFactory.class);
        Job scrollJob = mock(Job.class);
        when(scrollJob.allInputFields()).thenReturn(List.of("@timestamp"));
        when(scrollFactory.job()).thenReturn(scrollJob);
        when(scrollFactory.fetchFieldCapabilities()).thenReturn(timeFieldConflictResponse());
        dataExtractorFactory = scrollFactory;
        resetExtractorForCcsTest(withNewProject);

        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        GetBucketsAction.Response emptyResponse = new GetBucketsAction.Response(new QueryPage<>(List.of(), 0, Bucket.RESULTS_FIELD));
        when(getBucketsFuture.actionGet()).thenReturn(emptyResponse);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        verify(scrollFactory).excludeProject("new_project");
        verify(auditor).error(eq(jobId), argThat(msg -> msg.contains("excluded project [new_project]")));
    }

    public void testScopeChangeNoAnomaliesEmitsOnlyOneWarning() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));
        List<LinkedClusterState> withNewProject = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("new_project", LinkedClusterState.Status.AVAILABLE, null, 20)
        );

        currentTime = 1_000_000L;
        stats.update(baseline);
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withNewProject);
        }
        currentTime += 30_000;

        resetExtractorForCcsTest(withNewProject);

        // Mock GetBucketsAction to return zero elevated buckets
        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        GetBucketsAction.Response emptyResponse = new GetBucketsAction.Response(new QueryPage<>(List.of(), 0, Bucket.RESULTS_FIELD));
        when(getBucketsFuture.actionGet()).thenReturn(emptyResponse);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // Only one warning (scope change), no anomaly warning
        verify(auditor, times(1)).warning(eq(jobId), argThat(msg -> msg.contains("linked")));
        verify(auditor, never()).warning(eq(jobId), argThat(msg -> msg.contains("Elevated anomaly")));
    }

    public void testUnlinkAnomalyCorrelationWarning() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("removed_project", LinkedClusterState.Status.AVAILABLE, null, 15)
        );
        List<LinkedClusterState> afterUnlink = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));

        currentTime = 1_000_000L;
        stats.update(baseline);

        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(afterUnlink);
        }
        currentTime += 30_000;

        resetExtractorForCcsTest(afterUnlink);

        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        Bucket b1 = mock(Bucket.class);
        when(b1.getTimestamp()).thenReturn(new Date(currentTime - 20_000));
        Bucket b2 = mock(Bucket.class);
        when(b2.getTimestamp()).thenReturn(new Date(currentTime - 10_000));
        Bucket b3 = mock(Bucket.class);
        when(b3.getTimestamp()).thenReturn(new Date(currentTime - 5_000));
        GetBucketsAction.Response bucketsResponse = new GetBucketsAction.Response(
            new QueryPage<>(List.of(b1, b2, b3), 3, Bucket.RESULTS_FIELD)
        );
        when(getBucketsFuture.actionGet()).thenReturn(bucketsResponse);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        ArgumentCaptor<String> warningCaptor = ArgumentCaptor.forClass(String.class);
        verify(auditor, times(2)).warning(eq(jobId), warningCaptor.capture());
        List<String> warnings = warningCaptor.getAllValues();

        // First warning: scope change with unlink
        assertThat(warnings.get(0), containsString("unlinked"));
        assertThat(warnings.get(0), containsString("removed_project"));

        // Second warning: anomaly correlation referencing the unlinked project and bucket count
        assertThat(warnings.get(1), containsString("Elevated anomaly scores"));
        assertThat(warnings.get(1), containsString("removed_project unlinked"));
        assertThat(warnings.get(1), containsString("3"));

        // Verify GetBucketsAction request parameters
        ArgumentCaptor<GetBucketsAction.Request> bucketsRequestCaptor = ArgumentCaptor.forClass(GetBucketsAction.Request.class);
        verify(client).execute(same(GetBucketsAction.INSTANCE), bucketsRequestCaptor.capture());
        GetBucketsAction.Request bucketsRequest = bucketsRequestCaptor.getValue();
        assertThat(bucketsRequest.getJobId(), equalTo(jobId));
        assertThat(bucketsRequest.isExcludeInterim(), is(true));
        assertThat(bucketsRequest.getAnomalyScore(), equalTo(75.0));
    }

    public void testAnomalyCorrelationWithSimultaneousLinkAndUnlink() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("departing", LinkedClusterState.Status.AVAILABLE, null, 15)
        );
        // "departing" leaves and "arriving" appears at the same time
        List<LinkedClusterState> afterSwap = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("arriving", LinkedClusterState.Status.AVAILABLE, null, 20)
        );

        currentTime = 1_000_000L;
        stats.update(baseline);

        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(afterSwap);
        }
        currentTime += 30_000;

        resetExtractorForCcsTest(afterSwap);

        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        Bucket elevated = mock(Bucket.class);
        when(elevated.getTimestamp()).thenReturn(new Date(currentTime - 5_000));
        GetBucketsAction.Response bucketsResponse = new GetBucketsAction.Response(
            new QueryPage<>(List.of(elevated), 1, Bucket.RESULTS_FIELD)
        );
        when(getBucketsFuture.actionGet()).thenReturn(bucketsResponse);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        ArgumentCaptor<String> warningCaptor = ArgumentCaptor.forClass(String.class);
        verify(auditor, times(2)).warning(eq(jobId), warningCaptor.capture());
        List<String> warnings = warningCaptor.getAllValues();

        // Scope change warning should mention both linked and unlinked
        assertThat(warnings.get(0), containsString("arriving"));
        assertThat(warnings.get(0), containsString("linked"));
        assertThat(warnings.get(0), containsString("departing"));
        assertThat(warnings.get(0), containsString("unlinked"));

        // Anomaly correlation warning should contain the combined summary
        assertThat(warnings.get(1), containsString("Elevated anomaly scores"));
        assertThat(warnings.get(1), containsString("arriving linked"));
        assertThat(warnings.get(1), containsString("departing unlinked"));
        assertThat(warnings.get(1), containsString("1"));
    }

    public void testAnomalyLookbackErrorDoesNotPreventScopeChangeAnnotation() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));
        List<LinkedClusterState> withNewProject = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("new_project", LinkedClusterState.Status.AVAILABLE, null, 20)
        );

        currentTime = 1_000_000L;
        stats.update(baseline);
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withNewProject);
        }
        currentTime += 30_000;

        resetExtractorForCcsTest(withNewProject);

        // GetBucketsAction throws - simulating an internal error during anomaly lookback
        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        when(getBucketsFuture.actionGet()).thenThrow(new RuntimeException("simulated bucket lookup failure"));
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // Scope change annotation should still be persisted despite bucket lookup failure
        ArgumentCaptor<BulkRequest> bulkCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkCaptor.capture(), any());
        BulkRequest annotationBulk = bulkCaptor.getValue();
        assertThat(annotationBulk.requests(), hasSize(1));
        IndexRequest indexRequest = (IndexRequest) annotationBulk.requests().get(0);
        String annotationSource = indexRequest.source().utf8ToString();
        assertThat(annotationSource, containsString("search_scope_changed"));
        assertThat(annotationSource, containsString("new_project"));

        // Scope change warning emitted, but no anomaly warning (due to the error)
        verify(auditor, times(1)).warning(eq(jobId), argThat(msg -> msg.contains("linked")));
        verify(auditor, never()).warning(eq(jobId), argThat(msg -> msg.contains("Elevated anomaly")));
    }

    public void testScopeChangeAnnotationOnUnlink() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("departing", LinkedClusterState.Status.AVAILABLE, null, 15)
        );
        List<LinkedClusterState> withoutDeparting = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10)
        );

        currentTime = 1_000_000L;
        stats.update(baseline);

        // Build up 11 consecutive absences spanning > 5 minutes
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withoutDeparting);
        }

        // The 12th cycle confirms the unlink
        currentTime += 30_000;
        resetExtractorForCcsTest(withoutDeparting);

        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        GetBucketsAction.Response emptyBuckets = new GetBucketsAction.Response(new QueryPage<>(List.of(), 0, Bucket.RESULTS_FIELD));
        when(getBucketsFuture.actionGet()).thenReturn(emptyBuckets);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // Verify annotation was persisted with unlinked event
        ArgumentCaptor<BulkRequest> bulkCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkCaptor.capture(), any());
        BulkRequest annotationBulk = bulkCaptor.getValue();
        assertThat(annotationBulk.requests(), hasSize(1));
        IndexRequest indexRequest = (IndexRequest) annotationBulk.requests().get(0);
        String annotationSource = indexRequest.source().utf8ToString();
        assertThat(annotationSource, containsString("search_scope_changed"));
        assertThat(annotationSource, containsString("departing"));

        // Verify the warning message references unlinking
        ArgumentCaptor<String> warningCaptor = ArgumentCaptor.forClass(String.class);
        verify(auditor, times(1)).warning(eq(jobId), warningCaptor.capture());
        assertThat(warningCaptor.getValue(), containsString("unlinked"));
        assertThat(warningCaptor.getValue(), containsString("departing"));
    }

    public void testScopeChangeAnnotationOnRelink() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> baseline = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("flapping", LinkedClusterState.Status.AVAILABLE, null, 15)
        );
        List<LinkedClusterState> withoutFlapping = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));
        List<LinkedClusterState> withFlapping = List.of(
            new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10),
            new LinkedClusterState("flapping", LinkedClusterState.Status.AVAILABLE, null, 15)
        );

        // Phase 1: Establish baseline with both projects
        currentTime = 1_000_000L;
        stats.update(baseline);

        // Phase 2: "flapping" disappears and stabilizes as unlinked
        for (int i = 0; i < 12; i++) {
            currentTime += 30_000;
            CrossClusterSearchStats.ScopeChangeResult r = stats.update(withoutFlapping);
            if (i == 11) {
                assertTrue("12th cycle should confirm unlink", r.scopeChanged());
                assertThat(r.confirmedUnlinks(), equalTo(java.util.Set.of("flapping")));
            }
        }

        // Phase 3: "flapping" reappears and stabilizes as linked again
        for (int i = 0; i < 11; i++) {
            currentTime += 30_000;
            stats.update(withFlapping);
        }

        // The 12th relink cycle will confirm the scope change
        currentTime += 30_000;
        resetExtractorForCcsTest(withFlapping);

        @SuppressWarnings("unchecked")
        ActionFuture<GetBucketsAction.Response> getBucketsFuture = mock(ActionFuture.class);
        GetBucketsAction.Response emptyBuckets = new GetBucketsAction.Response(new QueryPage<>(List.of(), 0, Bucket.RESULTS_FIELD));
        when(getBucketsFuture.actionGet()).thenReturn(emptyBuckets);
        when(client.execute(same(GetBucketsAction.INSTANCE), any())).thenReturn(getBucketsFuture);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // Verify annotation was persisted for the relink
        ArgumentCaptor<BulkRequest> bulkCaptor = ArgumentCaptor.forClass(BulkRequest.class);
        verify(client, atMost(2)).execute(eq(TransportBulkAction.TYPE), bulkCaptor.capture(), any());
        BulkRequest annotationBulk = bulkCaptor.getValue();
        assertThat(annotationBulk.requests(), hasSize(1));
        IndexRequest indexRequest = (IndexRequest) annotationBulk.requests().get(0);
        String annotationSource = indexRequest.source().utf8ToString();
        assertThat(annotationSource, containsString("search_scope_changed"));
        assertThat(annotationSource, containsString("flapping"));

        // Verify the warning message references linking (this is the relink event)
        ArgumentCaptor<String> warningCaptor = ArgumentCaptor.forClass(String.class);
        verify(auditor, times(1)).warning(eq(jobId), warningCaptor.capture());
        assertThat(warningCaptor.getValue(), containsString("linked"));
        assertThat(warningCaptor.getValue(), containsString("flapping"));
    }

    public void testRealtimeWhenEndEqualsStartShouldNotExtractOrFlush() throws Exception {
        long hourMs = TimeValue.timeValueHours(1).millis();
        currentTime = hourMs + TimeValue.timeValueMinutes(30).millis();
        DatafeedJob datafeedJob = createDatafeedJob(hourMs, 0L, hourMs - 1, -1, true, DELAYED_DATA_FREQ);

        datafeedJob.runRealtime();

        verify(dataExtractorFactory, never()).newExtractor(anyLong(), anyLong());
        verify(client, never()).execute(same(FlushJobAction.INSTANCE), any());
    }

    public void testBaselineCycleDoesNotTriggerAnnotation() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime));

        List<LinkedClusterState> projects = List.of(new LinkedClusterState("origin", LinkedClusterState.Status.AVAILABLE, null, 10));

        currentTime = 1_000_000L;
        resetExtractorForCcsTest(projects);

        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, false, DELAYED_DATA_FREQ, stats);
        assertNull(datafeedJob.runLookBack(0L, 1000L));

        // No scope change warnings on baseline
        verify(auditor, never()).warning(eq(jobId), argThat(msg -> msg.contains("scope changed")));
        verify(client, never()).execute(same(GetBucketsAction.INSTANCE), any());
    }

    private static FieldCapabilitiesResponse timeFieldConflictResponse() {
        return new FieldCapabilitiesResponse(
            new String[] { "logs-*" },
            Map.of(
                "@timestamp",
                Map.of("date", fieldCaps("@timestamp", "date", "logs-*"), "long", fieldCaps("@timestamp", "long", "new_project:logs-*"))
            )
        );
    }

    private static FieldCapabilities fieldCaps(String field, String type, String index) {
        return new FieldCapabilities(
            field,
            type,
            false,
            true,
            true,
            null,
            false,
            null,
            false,
            new String[] { index },
            null,
            null,
            null,
            null,
            null,
            null,
            Map.of()
        );
    }

    @SuppressWarnings("unchecked")
    private void resetExtractorForCcsTest(List<LinkedClusterState> linkedClusterStates) throws IOException {
        dataExtractor = mock(DataExtractor.class);
        when(dataExtractor.hasNext()).thenReturn(true).thenReturn(false);
        byte[] contentBytes = "content".getBytes(StandardCharsets.UTF_8);
        InputStream inputStream = new ByteArrayInputStream(contentBytes);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(new SearchInterval(1000L, 2000L), Optional.of(inputStream), linkedClusterStates)
        );
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(dataExtractor);

        DataCounts dataCounts = new DataCounts(
            jobId,
            1,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            new Date(0),
            new Date(0),
            new Date(0),
            new Date(0),
            new Date(0),
            Instant.now()
        );

        PostDataAction.Request expectedRequest = new PostDataAction.Request(jobId);
        expectedRequest.setDataDescription(dataDescription.build());
        expectedRequest.setContent(new BytesArray(contentBytes), XContentType.JSON);
        when(client.execute(same(PostDataAction.INSTANCE), eq(expectedRequest))).thenReturn(postDataFuture);
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(dataCounts));
    }

    public void testEffectiveMaxConsecutiveExtractionFailures() {
        long frequencyMs = TimeValue.timeValueMinutes(10).millis();
        long searchesPerDay = createDatafeedJobWithExtractionFailureThreshold(frequencyMs, null).numberOfSearchesIn24Hours();
        assertThat(searchesPerDay, equalTo(TimeValue.timeValueDays(1).millis() / frequencyMs));

        // Unset defaults to a day's worth of searches so a persistently broken datafeed surfaces within a day.
        assertThat(
            createDatafeedJobWithExtractionFailureThreshold(frequencyMs, null).effectiveMaxConsecutiveExtractionFailures(),
            equalTo(searchesPerDay)
        );

        // An explicit positive value is used verbatim.
        assertThat(
            createDatafeedJobWithExtractionFailureThreshold(frequencyMs, 42).effectiveMaxConsecutiveExtractionFailures(),
            equalTo(42L)
        );

        // -1 is no longer a user-facing option (the config builder maps it to the default), but a legacy -1 arriving over the
        // wire from an older node is returned verbatim; DatafeedRunner treats any non-positive threshold as "never stop".
        assertThat(
            createDatafeedJobWithExtractionFailureThreshold(frequencyMs, -1).effectiveMaxConsecutiveExtractionFailures(),
            equalTo(-1L)
        );

        // When the frequency is longer than a day, numberOfSearchesIn24Hours() is 0, so the default floors at 1.
        long lowFrequencyMs = TimeValue.timeValueDays(2).millis();
        assertThat(createDatafeedJobWithExtractionFailureThreshold(lowFrequencyMs, null).numberOfSearchesIn24Hours(), equalTo(0L));
        assertThat(
            createDatafeedJobWithExtractionFailureThreshold(lowFrequencyMs, null).effectiveMaxConsecutiveExtractionFailures(),
            equalTo(1L)
        );
    }

    public void testFirstRealtimeAfterLongGapShouldFinalizeLastRecordBucketThenSkipGap() throws Exception {
        // Raw row inside a bucket: autodetect has finalized only up to floor(record), so the bucket [10m, 11m) is still open.
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000")));
    }

    public void testBucketStampedLastRecordShouldBeFinalizedBeforeSkip() throws Exception {
        // A bucket-stamped row sits on the bucket start, which equals the finalized end while its bucket is still open.
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000")));
    }

    public void testJobLatencyShouldExtendAdvanceBeforeSkip() throws Exception {
        latencyMs = 2 * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 8 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 780000", "skip 86400000000", "advance 86400120000")));
    }

    public void testUnalignedRealtimeStartShouldSkipOnlyToStartOfItsBucket() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 30_000, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86399940000", "advance 86400060000")));
    }

    public void testAdvanceOverExactlyMaxEmptyBucketsShouldNotSkip() throws Exception {
        // The real-time advance target is 10,000 buckets after 11m, the end of the last record's bucket.
        long realtimeEnd = 11 * MINUTE_MS + 10_000 * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(realtimeEnd - 2 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, realtimeEnd);

        assertThat(flushes(), equalTo(List.of("interim", "advance 600660000")));
    }

    public void testAdvanceOverOneBucketMoreThanMaxShouldSkip() throws Exception {
        long realtimeEnd = 11 * MINUTE_MS + 10_001 * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(realtimeEnd - 2 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, realtimeEnd);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 600720000", "advance 600720000")));
    }

    public void testDslDatafeedAfterLongGapShouldNotSkip() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS, false);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 86400120000")));
    }

    public void testJobWithoutRecordsShouldNotSkip() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, -1, 0);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 86400120000")));
    }

    public void testRestartWithNoNewRecordsShouldSkipFromJobLatestRecord() throws Exception {
        // Restart state: last finalized bucket starts at 9m (inclusive end 10m - 1), latest record at 10m30s.
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, 10 * MINUTE_MS - 1, 10 * MINUTE_MS + 30_000, -1, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000")));
    }

    public void testRestartWithModelClockNearNowShouldNotSkip() throws Exception {
        // Earlier real-time runs already advanced the model clock to a minute ago, long after the last record.
        DatafeedJob datafeedJob = jobAfterLookback(
            SPARSE_NOW,
            0,
            SPARSE_NOW - MINUTE_MS - 1,
            10 * MINUTE_MS + 30_000,
            -1,
            SPARSE_NOW - MINUTE_MS
        );

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 86400120000")));
    }

    public void testCatchUpWindowEndingLongAfterLastRecordShouldSkipBeforeAdvance() throws Exception {
        // A failed lookback leaves real-time to read the whole range. Its window ends long after the last record.
        skipLongEmptyGaps = true;
        bucketSpanMs = MINUTE_MS;
        when(delayedDataDetector.getWindow()).thenReturn(0L);
        currentTime = SPARSE_NOW;
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(10 * MINUTE_MS + 30_000)));
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW);
        givenFlushAcks(11 * MINUTE_MS, SPARSE_NOW, SPARSE_NOW);
        DatafeedJob datafeedJob = createDatafeedJob(MINUTE_MS, 0, -1, -1, false);

        datafeedJob.runRealtime();

        assertThat(flushes(), equalTo(List.of("advance 660000", "skip 86400000000", "advance 86400000000")));
    }

    public void testFailedSkipShouldRetryBeforeAdvancingToEnd() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(flushJobFuture.actionGet()).thenThrow(new RuntimeException("flush failed"))
            .thenReturn(flushAck(11 * MINUTE_MS), flushAck(SPARSE_NOW), flushAck(SPARSE_NOW + 4 * MINUTE_MS));

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);
        assertThat(flushes(), equalTo(List.of("interim", "advance 660000")));

        runFirstRealtime(datafeedJob, SPARSE_NOW + 4 * MINUTE_MS);
        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "advance 660000", "skip 86400000000", "advance 86400240000")));
    }

    public void testFailedSkipShouldNameGapAndBucketSpanAndKeepShouldStop() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(flushJobFuture.actionGet()).thenThrow(new ElasticsearchStatusException("job is closed", RestStatus.CONFLICT));

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        DatafeedJob.AnalysisProblemException e = expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);

        assertThat(e.shouldStop, is(true));
        String message = ExceptionsHelper.unwrapCause(e).getMessage();
        assertThat(message, containsString("could not skip 1439989 empty bucket spans of 1m"));
        assertThat(message, containsString("from 1970-01-01T00:11:00.000Z to 1972-09-27T00:00:00.000Z"));
        assertThat(message, containsString("The cause is: job is closed."));
    }

    public void testDelayedDataWindowShouldKeepCheckWindowBucketsOutOfSkip() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(delayedDataDetector.getWindow()).thenReturn(5 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        // The skip stops 5 minutes before the real-time start, so those buckets are written for the delayed data check.
        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86399700000", "advance 86400120000")));
    }

    public void testLatencyLongerThanGapShouldNotSkip() throws Exception {
        latencyMs = SPARSE_NOW - 20 * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        // The last record's bucket only finalizes at its end plus latency, which leaves fewer than the limit of empty buckets.
        assertThat(flushes(), equalTo(List.of("interim", "advance 86400120000")));
    }

    public void testSkipShouldAuditGapAndRange() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(auditor, atLeastOnce()).info(eq(jobId), messages.capture());
        assertThat(
            messages.getAllValues(),
            hasItem(
                "Datafeed skipped 1439989 empty bucket spans of 1m from 1970-01-01T00:11:00.000Z to 1972-09-27T00:00:00.000Z."
                    + " The job has no results for this period. Detectors such as count and low_count do not report it."
            )
        );
    }

    public void testFailedSkipAfterSuccessfulAdvanceShouldRetrySkipBeforePostingData() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        // The lookback posted once. Real-time has a batch ready on each cycle.
        when(dataExtractor.hasNext()).thenReturn(true, false, true, false);
        when(dataExtractor.next()).thenAnswer(
            invocation -> new DataExtractor.DataResult(
                new SearchInterval(SPARSE_NOW, SPARSE_NOW + 1000L),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            )
        );
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + 4 * MINUTE_MS);
        when(flushJobFuture.actionGet()).thenReturn(flushAck(11 * MINUTE_MS))
            .thenThrow(new RuntimeException("skip failed"))
            .thenReturn(flushAck(SPARSE_NOW), flushAck(SPARSE_NOW + 4 * MINUTE_MS));

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);
        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000")));
        verify(postDataFuture, times(1)).actionGet();

        currentTime = SPARSE_NOW + 4 * MINUTE_MS;
        datafeedJob.runRealtime();

        // The advance is not repeated: its acknowledgement was recorded. The retried skip comes before the second post.
        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "skip 86400000000", "advance 86400240000")));
        verify(postDataFuture, times(2)).actionGet();
    }

    public void testSecondRealtimeCycleAfterSkipShouldNotSkipAgain() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        givenFlushAcks(11 * MINUTE_MS, SPARSE_NOW, SPARSE_NOW + 2 * MINUTE_MS, SPARSE_NOW + 4 * MINUTE_MS);
        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        runFirstRealtime(datafeedJob, SPARSE_NOW + 4 * MINUTE_MS);

        assertThat(
            flushes(),
            equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000", "advance 86400240000"))
        );
    }

    public void testRestartWithStartNowAfterLongGapShouldOnlySkipToStartTime() throws Exception {
        skipLongEmptyGaps = true;
        bucketSpanMs = MINUTE_MS;
        when(delayedDataDetector.getWindow()).thenReturn(TimeValue.timeValueHours(2).millis());
        // No lookback range exists, so only skipToStartTime tells the datafeed where the model clock is.
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(new DataCounts(jobId)));
        currentTime = SPARSE_NOW;
        givenFlushAcks(SPARSE_NOW, SPARSE_NOW + 2 * MINUTE_MS);
        DatafeedJob datafeedJob = createDatafeedJob(MINUTE_MS, 0, 10 * MINUTE_MS - 1, 10 * MINUTE_MS + 30_000, true);

        datafeedJob.runLookBack(SPARSE_NOW, null);
        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("skip " + SPARSE_NOW, "advance " + (SPARSE_NOW + 2 * MINUTE_MS))));
        ArgumentCaptor<String> messages = ArgumentCaptor.forClass(String.class);
        verify(auditor, atLeastOnce()).info(eq(jobId), messages.capture());
        assertThat(messages.getAllValues().toString(), not(containsString("Datafeed skipped")));
    }

    public void testIsolatedDatafeedAfterLongGapShouldNotFlush() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        datafeedJob.isolate();

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim")));
    }

    public void testGapFullSizeAboveLimitShouldSkipEvenWhenDelayedDataWindowTrimsItBelowLimit() throws Exception {
        long realtimeEnd = 11 * MINUTE_MS + 11_000 * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(realtimeEnd - 2 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        // The gap holds 10,998 buckets. Without the 1,440 bucket window kept for the delayed data check the skip covers 9,558.
        when(delayedDataDetector.getWindow()).thenReturn(1_440 * MINUTE_MS);

        runFirstRealtime(datafeedJob, realtimeEnd);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 574140000", "advance 660660000")));
    }

    public void testEmptyGapBetweenLookbackChunksShouldSkipBeforePostingSecondChunk() throws Exception {
        skipLongEmptyGaps = true;
        bucketSpanMs = MINUTE_MS;
        when(delayedDataDetector.getWindow()).thenReturn(0L);
        currentTime = SPARSE_NOW + HOUR_MS;
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(10 * MINUTE_MS + 30_000)));
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + HOUR_MS);
        when(dataExtractor.hasNext()).thenReturn(true, true, false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(
                new SearchInterval(0L, 11 * MINUTE_MS),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            ),
            new DataExtractor.DataResult(
                new SearchInterval(SPARSE_NOW, SPARSE_NOW + MINUTE_MS),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            )
        );
        givenFlushAcks(11 * MINUTE_MS, SPARSE_NOW, SPARSE_NOW + HOUR_MS);
        DatafeedJob datafeedJob = createDatafeedJob(MINUTE_MS, 0, -1, -1, false);

        datafeedJob.runLookBack(0L, null);

        assertThat(flushes(), equalTo(List.of("advance 660000", "skip 86400000000", "interim")));
        verify(postDataFuture, times(2)).actionGet();
    }

    public void testCatchUpChunkStartingLongAfterLastRecordShouldSkipBeforePostingIt() throws Exception {
        // The real-time start is near the last record, so only the chunk start shows the gap.
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(
                new SearchInterval(SPARSE_NOW, SPARSE_NOW + 1000L),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            )
        );
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + 2 * MINUTE_MS);
        List<String> events = new ArrayList<>();
        FlushJobAction.Response[] acks = { flushAck(11 * MINUTE_MS), flushAck(SPARSE_NOW), flushAck(SPARSE_NOW + 2 * MINUTE_MS) };
        int[] next = { 0 };
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            events.add("flush");
            return acks[next[0]++];
        });
        when(postDataFuture.actionGet()).thenAnswer(invocation -> {
            events.add("post");
            return new PostDataAction.Response(countsWithLatestRecord(SPARSE_NOW + 500));
        });

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        datafeedJob.runRealtime();

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000")));
        // Real-time sends the preservation advance, then the skip, then the post, then the final advance.
        assertThat(events, equalTo(List.of("flush", "flush", "post", "flush")));
    }

    public void testDatafeedIsolatedDuringSkipShouldNotPostChunk() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(
                new SearchInterval(SPARSE_NOW, SPARSE_NOW + 1000L),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            )
        );
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + 2 * MINUTE_MS);
        int[] flushCount = { 0 };
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            // The second real-time flush is the skip: isolate while it is in flight.
            if (++flushCount[0] == 2) {
                datafeedJob.isolate();
            }
            return flushAck(flushCount[0] == 1 ? 11 * MINUTE_MS : SPARSE_NOW);
        });

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        datafeedJob.runRealtime();

        // Only the lookback posted.
        verify(postDataFuture, times(1)).actionGet();
    }

    public void testDatafeedIsolatedDuringPreservationAdvanceShouldNotSendSkipOrFinalAdvance() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(SPARSE_NOW, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        int[] flushCount = { 0 };
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            // The first real-time flush is the preservation advance: isolate while it is in flight.
            if (++flushCount[0] == 1) {
                datafeedJob.isolate();
            }
            return flushAck(11 * MINUTE_MS);
        });

        runFirstRealtime(datafeedJob, SPARSE_NOW + 2 * MINUTE_MS);

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000")));
    }

    public void testChunkWhoseFirstRecordIsFarAfterItsStartShouldSkipBeforePostingIt() throws Exception {
        // The chunk starts right after the last record, as a retry window after a failed lookback does. Only its first record
        // shows the gap.
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, SPARSE_NOW + 2 * MINUTE_MS, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + 2 * MINUTE_MS);
        List<String> events = recordEvents(SPARSE_NOW + 500);

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        datafeedJob.runRealtime();

        assertThat(flushes(), equalTo(List.of("interim", "advance 660000", "skip 86400000000", "advance 86400120000")));
        assertThat(events, equalTo(List.of("flush", "flush", "post", "flush")));
    }

    public void testGapBetweenBatchesOfOneResponseShouldSkipBetweenThePosts() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, SPARSE_NOW + 2 * MINUTE_MS, 12 * MINUTE_MS + 1000, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(SPARSE_NOW + 2 * MINUTE_MS);
        List<String> events = recordEvents(12 * MINUTE_MS + 1000, SPARSE_NOW + 500);

        currentTime = SPARSE_NOW + 2 * MINUTE_MS;
        datafeedJob.runRealtime();

        // Post of the first segment, then the preservation advance and the skip, then the second post, then the final advance.
        assertThat(events, equalTo(List.of("post", "flush", "flush", "post", "flush")));
        assertThat(flushes(), equalTo(List.of("interim", "advance 780000", "skip 86400000000", "advance 86400120000")));
    }

    public void testBatchesFarApartShouldFlushTwiceBetweenEachPairOfPosts() throws Exception {
        int segments = 5;
        long gapMs = (EmptyGapPolicy.MAX_EMPTY_BUCKETS_TO_MATERIALISE + 2) * MINUTE_MS;
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        long[] firstRecordMs = new long[segments];
        long[] latestRecordMs = new long[segments];
        for (int i = 0; i < segments; i++) {
            firstRecordMs[i] = 12 * MINUTE_MS + i * gapMs;
            latestRecordMs[i] = firstRecordMs[i] + 500;
        }
        when(dataExtractor.hasNext()).thenReturn(true, false);
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, firstRecordMs[segments - 1] + 2 * MINUTE_MS, firstRecordMs));
        long end = firstRecordMs[segments - 1] + 2 * MINUTE_MS;
        when(dataExtractor.getEndTime()).thenReturn(end);
        List<String> events = recordEvents(Arrays.copyOf(latestRecordMs, segments));

        currentTime = end;
        datafeedJob.runRealtime();

        // One post per segment. Each gap costs the preservation advance and the skip, and the cycle ends with one advance.
        assertThat(events.stream().filter("post"::equals).count(), equalTo((long) segments));
        assertThat(flushes().stream().filter(f -> f.startsWith("skip")).count(), equalTo((long) segments - 1));
        assertThat(flushes().size(), equalTo(1 + 2 * (segments - 1) + 1));
    }

    public void testFailedPostOfFirstBatchShouldKeepLaterBatchesForTheNextSearch() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        long end = SPARSE_NOW + 2 * MINUTE_MS;
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, end, 12 * MINUTE_MS + 1000, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(end);
        when(postDataFuture.actionGet()).thenThrow(new RuntimeException("post failed"));

        currentTime = end;
        expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);

        // Only the lookback and the failed post were sent, and the unsent batch starts after the checkpoint.
        verify(postDataFuture, times(2)).actionGet();
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(SPARSE_NOW - 1));
        assertThat(flushes().stream().anyMatch(f -> f.startsWith("skip")), is(false));
    }

    public void testFailedPostOfLastBatchShouldCheckpointToTheEndOfTheSearch() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        long end = SPARSE_NOW + 2 * MINUTE_MS;
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, end, 12 * MINUTE_MS + 1000, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(end + HOUR_MS);
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(12 * MINUTE_MS + 1000)))
            .thenThrow(new RuntimeException("post failed"));

        currentTime = end;
        expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);

        // The checkpoint is the end of this response's search, not the end of the whole extraction.
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(end - 1));
    }

    public void testStopDuringGapSkipShouldNotPostTheNextBatch() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        long end = SPARSE_NOW + 2 * MINUTE_MS;
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, end, 12 * MINUTE_MS + 1000, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(end);
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(12 * MINUTE_MS + 1000)));
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            FlushJobAction.Request request = flushJobRequests.getAllValues().get(flushJobRequests.getAllValues().size() - 1);
            if (request.getSkipTime() != null) {
                datafeedJob.stop();
            }
            return flushAck(request.getSkipTime() != null ? Long.parseLong(request.getSkipTime()) : 12 * MINUTE_MS);
        });

        currentTime = end;
        datafeedJob.runRealtime();

        // The lookback and the first batch posted. The second batch waits for the next start.
        verify(postDataFuture, times(2)).actionGet();
        assertThat(datafeedJob.lastEndTimeMs(), equalTo(12 * MINUTE_MS + 1000));
    }

    public void testStopDuringPreservationAdvanceShouldNotPostBatch() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        when(dataExtractor.hasNext()).thenReturn(true, false);
        long end = SPARSE_NOW + 2 * MINUTE_MS;
        when(dataExtractor.next()).thenReturn(esqlResult(12 * MINUTE_MS, end, SPARSE_NOW));
        when(dataExtractor.getEndTime()).thenReturn(end);
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            FlushJobAction.Request request = flushJobRequests.getAllValues().get(flushJobRequests.getAllValues().size() - 1);
            if (request.getAdvanceTime() != null) {
                datafeedJob.stop();
            }
            return flushAck(11 * MINUTE_MS);
        });

        currentTime = end;
        // Nothing is posted in the cycle, so it reports no data.
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);

        verify(postDataFuture, times(1)).actionGet();
        assertThat(flushes().stream().anyMatch(f -> f.startsWith("skip")), is(false));
    }

    @SuppressWarnings("unchecked")
    public void testGapSkipAfterFailedPostShouldUseTheNativeLatestRecord() throws Exception {
        DatafeedJob datafeedJob = jobAfterLookback(12 * MINUTE_MS, 0, -1, -1, 10 * MINUTE_MS + 30_000, 10 * MINUTE_MS);
        long end = SPARSE_NOW + 2 * MINUTE_MS;
        when(dataExtractor.hasNext()).thenReturn(true, false, true, false);
        when(dataExtractor.next()).thenReturn(
            esqlResult(12 * MINUTE_MS, end, 12 * MINUTE_MS + 1000),
            esqlResult(12 * MINUTE_MS, end, SPARSE_NOW)
        );
        when(dataExtractor.getEndTime()).thenReturn(end);
        when(postDataFuture.actionGet()).thenThrow(new RuntimeException("no answer"))
            .thenReturn(new PostDataAction.Response(countsWithLatestRecord(SPARSE_NOW + 500)));
        // The native process did receive the failed post, so its live counts hold a record the job never saw acknowledged.
        ActionFuture<GetJobsStatsAction.Response> statsFuture = mock(ActionFuture.class);
        when(client.execute(same(GetJobsStatsAction.INSTANCE), any())).thenReturn(statsFuture);
        when(statsFuture.actionGet()).thenReturn(
            new GetJobsStatsAction.Response(
                new QueryPage<>(
                    List.of(
                        new GetJobsStatsAction.Response.JobStats(
                            jobId,
                            countsWithLatestRecord(12 * MINUTE_MS + 1000),
                            null,
                            null,
                            JobState.OPENED,
                            null,
                            null,
                            null,
                            new TimingStats(jobId)
                        )
                    ),
                    1,
                    Job.RESULTS_FIELD
                )
            )
        );
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            FlushJobAction.Request request = flushJobRequests.getAllValues().get(flushJobRequests.getAllValues().size() - 1);
            String target = request.getSkipTime() != null ? request.getSkipTime() : request.getAdvanceTime();
            return flushAck(target == null ? 11 * MINUTE_MS : Long.parseLong(target));
        });

        currentTime = end;
        expectThrows(DatafeedJob.AnalysisProblemException.class, datafeedJob::runRealtime);
        datafeedJob.runRealtime();

        // The skip starts from the record that the failed post delivered, not from the older acknowledged one.
        verify(client).execute(same(GetJobsStatsAction.INSTANCE), any());
        assertThat(flushes().contains("advance 780000"), is(true));
        assertThat(flushes().stream().anyMatch(f -> f.startsWith("skip")), is(true));
    }

    /** An ES|QL result with one row per post start. Each row is the text {@code content}, which the mocked post matches. */
    private static EsqlResult esqlResult(long startMs, long endMs, long... startTimesMs) throws IOException {
        StringBuilder ndjson = new StringBuilder();
        List<EsqlPayload.PostStart> starts = new ArrayList<>();
        for (int i = 0; i < startTimesMs.length; i++) {
            starts.add(new EsqlPayload.PostStart(ndjson.length(), startTimesMs[i]));
            ndjson.append("content");
        }
        BytesReference content = new BytesArray(ndjson.toString());
        return new EsqlResult(
            new SearchInterval(startMs, endMs),
            Optional.of(content.streamInput()),
            List.of(),
            startTimesMs.length,
            new EsqlPayload(content, starts)
        );
    }

    /** Records "post" and "flush" in call order. Each post reports the next of {@code latestRecordsMs} as its latest record. */
    private List<String> recordEvents(long... latestRecordsMs) {
        List<String> events = new ArrayList<>();
        int[] post = { 0 };
        when(flushJobFuture.actionGet()).thenAnswer(invocation -> {
            events.add("flush");
            FlushJobAction.Request request = flushJobRequests.getAllValues().get(flushJobRequests.getAllValues().size() - 1);
            String target = request.getSkipTime() != null ? request.getSkipTime() : request.getAdvanceTime();
            return flushAck(target == null ? 0L : Long.parseLong(target));
        });
        when(postDataFuture.actionGet()).thenAnswer(invocation -> {
            events.add("post");
            return new PostDataAction.Response(countsWithLatestRecord(latestRecordsMs[Math.min(post[0]++, latestRecordsMs.length - 1)]));
        });
        return events;
    }

    private DatafeedJob jobAfterLookback(
        long nowMs,
        long queryDelayMs,
        long jobFinalizedEndMs,
        long jobLatestRecordMs,
        long lookbackLatestRecordMs,
        long lookbackFinalizedEndMs
    ) throws Exception {
        return jobAfterLookback(
            nowMs,
            queryDelayMs,
            jobFinalizedEndMs,
            jobLatestRecordMs,
            lookbackLatestRecordMs,
            lookbackFinalizedEndMs,
            true
        );
    }

    /**
     * Runs a continuous lookback that ends at {@code nowMs - queryDelayMs} and posts records up to {@code lookbackLatestRecordMs}
     * (none if negative). The lookback flush acknowledges {@code lookbackFinalizedEndMs}, as autodetect does after the last record.
     */
    private DatafeedJob jobAfterLookback(
        long nowMs,
        long queryDelayMs,
        long jobFinalizedEndMs,
        long jobLatestRecordMs,
        long lookbackLatestRecordMs,
        long lookbackFinalizedEndMs,
        boolean skipLongEmptyGaps
    ) throws Exception {
        this.skipLongEmptyGaps = skipLongEmptyGaps;
        bucketSpanMs = MINUTE_MS;
        when(delayedDataDetector.getWindow()).thenReturn(0L);
        currentTime = nowMs;
        DataCounts counts = lookbackLatestRecordMs < 0 ? new DataCounts(jobId) : countsWithLatestRecord(lookbackLatestRecordMs);
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(counts));
        when(dataExtractor.getEndTime()).thenReturn(nowMs - queryDelayMs);
        // Acknowledgements after the lookback follow autodetect: the skip target, then the real-time advance target.
        long realtimeStart = nowMs - queryDelayMs;
        givenFlushAcks(
            lookbackFinalizedEndMs,
            Intervals.alignToCeil(Math.max(lookbackLatestRecordMs, jobLatestRecordMs) + 1, MINUTE_MS),
            Intervals.alignToFloor(realtimeStart, MINUTE_MS),
            nowMs
        );
        DatafeedJob datafeedJob = createDatafeedJob(MINUTE_MS, queryDelayMs, jobFinalizedEndMs, jobLatestRecordMs, false);
        try {
            datafeedJob.runLookBack(0L, null);
        } catch (DatafeedJob.EmptyDataCountException e) {
            // A lookback that posts nothing still flushes and then reports no data.
        }
        return datafeedJob;
    }

    private void runFirstRealtime(DatafeedJob datafeedJob, long nowMs) {
        currentTime = nowMs;
        // The extractor mock has no more data after the lookback, so real-time flushes and then reports no data.
        expectThrows(DatafeedJob.EmptyDataCountException.class, datafeedJob::runRealtime);
    }

    private void givenFlushAcks(long... finalizedEndsMs) {
        FlushJobAction.Response[] acks = new FlushJobAction.Response[finalizedEndsMs.length];
        for (int i = 0; i < finalizedEndsMs.length; i++) {
            acks[i] = flushAck(finalizedEndsMs[i]);
        }
        when(flushJobFuture.actionGet()).thenReturn(acks[0], Arrays.copyOfRange(acks, 1, acks.length));
    }

    private static FlushJobAction.Response flushAck(long finalizedEndMs) {
        return new FlushJobAction.Response(true, Instant.ofEpochMilli(finalizedEndMs));
    }

    /** Flush requests sent so far, as {@code skip <ms>}, {@code advance <ms>} or {@code interim}. */
    private List<String> flushes() {
        return flushJobRequests.getAllValues().stream().map(request -> {
            if (request.getSkipTime() != null) {
                return "skip " + request.getSkipTime();
            }
            return request.getAdvanceTime() == null ? "interim" : "advance " + request.getAdvanceTime();
        }).toList();
    }

    private void runRealtimeCycleAt(DatafeedJob datafeedJob, long now) throws Exception {
        currentTime = now;
        try {
            datafeedJob.runRealtime();
        } catch (DatafeedJob.EmptyDataCountException expected) {
            // Mock yields data only on the extractor's first next(); later cycles are empty but still reach the audit path.
        }
    }

    private static DataCounts countsWithLatestRecord(long latestRecordMs) {
        DataCounts counts = new DataCounts(jobId);
        counts.incrementProcessedRecordCount(1);
        counts.setLatestRecordTimeStamp(new Date(latestRecordMs));
        return counts;
    }

    /** Runs a realtime cycle that posts one batch whose latest record is {@code latestRecordMs}, then fails extracting the next. */
    private DatafeedJob createDatafeedJobFailingAfterBatchWithRecord(long latestRecordMs) throws Exception {
        when(postDataFuture.actionGet()).thenReturn(new PostDataAction.Response(countsWithLatestRecord(latestRecordMs)));
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(
                new SearchInterval(1000L, 2000L),
                Optional.of(new ByteArrayInputStream("content".getBytes(StandardCharsets.UTF_8))),
                List.of()
            )
        ).thenThrow(new RuntimeException("extraction failed"));
        DatafeedJob datafeedJob = createDatafeedJob(1000, 500, -1, -1, true);
        expectThrows(DatafeedJob.ExtractionProblemException.class, datafeedJob::runRealtime);
        return datafeedJob;
    }

    private DatafeedJob createDatafeedJobWithExtractionFailureThreshold(long frequencyMs, Integer maxConsecutiveExtractionFailures) {
        Supplier<Long> currentTimeSupplier = () -> currentTime;
        return new DatafeedJob(
            "datafeed-" + jobId,
            null,
            jobId,
            null,
            dataDescription.build(),
            frequencyMs,
            500,
            dataExtractorFactory,
            timingStatsReporter,
            client,
            auditor,
            new AnnotationPersister(resultsPersisterService),
            currentTimeSupplier,
            delayedDataDetector,
            null,
            maxConsecutiveExtractionFailures,
            -1,
            -1,
            false,
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime)),
            LongUnaryOperator.identity(),
            false,
            HOUR_MS,
            0
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously
    ) {
        return createDatafeedJob(
            frequencyMs,
            queryDelayMs,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            DELAYED_DATA_CHECK_FREQ.get(Settings.EMPTY).millis(),
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime))
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataFreq
    ) {
        return createDatafeedJob(
            frequencyMs,
            queryDelayMs,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            delayedDataFreq,
            new CrossClusterSearchStats(() -> Instant.ofEpochMilli(currentTime))
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataFreq,
        CrossClusterSearchStats crossClusterSearchStats
    ) {
        return createDatafeedJob(
            frequencyMs,
            queryDelayMs,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            delayedDataFreq,
            crossClusterSearchStats,
            "test-datafeed",
            null,
            null
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataFreq,
        CrossClusterSearchStats crossClusterSearchStats,
        String cloudCredentialId
    ) {
        return createDatafeedJob(
            frequencyMs,
            queryDelayMs,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            delayedDataFreq,
            crossClusterSearchStats,
            "datafeed-" + jobId,
            null,
            cloudCredentialId
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataFreq,
        CrossClusterSearchStats crossClusterSearchStats,
        String datafeedId,
        String projectRouting
    ) {
        return createDatafeedJob(
            frequencyMs,
            queryDelayMs,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            delayedDataFreq,
            crossClusterSearchStats,
            datafeedId,
            projectRouting,
            null
        );
    }

    private DatafeedJob createDatafeedJob(
        long frequencyMs,
        long queryDelayMs,
        long latestFinalBucketEndTimeMs,
        long latestRecordTimeMs,
        boolean haveSeenDataPreviously,
        long delayedDataFreq,
        CrossClusterSearchStats crossClusterSearchStats,
        String datafeedId,
        String projectRouting,
        String cloudCredentialId
    ) {
        Supplier<Long> currentTimeSupplier = () -> currentTime;
        return new DatafeedJob(
            datafeedId,
            projectRouting,
            jobId,
            cloudCredentialId,
            dataDescription.build(),
            frequencyMs,
            queryDelayMs,
            dataExtractorFactory,
            timingStatsReporter,
            client,
            auditor,
            new AnnotationPersister(resultsPersisterService),
            currentTimeSupplier,
            delayedDataDetector,
            null,
            null,
            latestFinalBucketEndTimeMs,
            latestRecordTimeMs,
            haveSeenDataPreviously,
            delayedDataFreq,
            crossClusterSearchStats,
            lastEndTimeForRecord,
            skipLongEmptyGaps,
            bucketSpanMs,
            latencyMs
        );
    }

    @SuppressWarnings("unchecked")
    private static <Response> Answer<Response> withResponse(Response response) {
        return invocationOnMock -> {
            ActionListener<Response> listener = (ActionListener<Response>) invocationOnMock.getArguments()[2];
            listener.onResponse(response);
            return null;
        };
    }

    private static BulkItemResponse bulkItemSuccess(String docId) {
        return BulkItemResponse.success(
            1,
            DocWriteRequest.OpType.INDEX,
            new IndexResponse(new ShardId(AnnotationIndex.WRITE_ALIAS_NAME, "uuid", 1), docId, 0, 0, 1, true)
        );
    }
}
