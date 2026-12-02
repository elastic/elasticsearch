/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.chunked;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DataSummary;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractor;
import org.junit.Before;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.mockito.AdditionalMatchers.lt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ChunkedDataExtractorTests extends ESTestCase {

    private static final long ESQL_TIME_BUCKET_MILLIS = 1_000L;

    private String jobId;
    private int scrollSize;
    private TimeValue chunkSpan;
    private DataExtractorFactory dataExtractorFactory;

    @Before
    public void setUpTests() {
        jobId = "test-job";
        scrollSize = 1000;
        chunkSpan = null;
        dataExtractorFactory = mock(DataExtractorFactory.class);
        when(dataExtractorFactory.esqlRowLimit()).thenReturn(EsqlDataExtractor.INJECTED_ROW_LIMIT);
    }

    public void testExtractionGivenNoData() throws IOException {
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(1000L, 2300L), new DataSummary(null, null, 0L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(1000L, 2300L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenSpecifiedChunk() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(1000L, 2300L), new DataSummary(1000L, 2300L, 10L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);
        InputStream inputStream3 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(1000L, 2000L), inputStream1, inputStream2);
        when(dataExtractorFactory.newExtractor(1000L, 2000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(2000L, 2300L), inputStream3);
        when(dataExtractorFactory.newExtractor(2000L, 2300L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        DataExtractor.Result result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 2000L)));
        assertEquals(inputStream1, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 2000L)));
        assertEquals(inputStream2, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(2000L, 2300L)));
        assertEquals(inputStream3, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(2000L, 2300L)));
        assertThat(result.data().isPresent(), is(false));

        verify(dataExtractorFactory).newExtractor(1000L, 2300L);
        verify(dataExtractorFactory).newExtractor(1000L, 2000L);
        verify(dataExtractorFactory).newExtractor(2000L, 2300L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenSpecifiedChunkAndAggs() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(1000L, 2300L),
            new DataSummary(1000L, 2200L, randomFrom(0L, 2L, 10000L))
        );
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L, true, 200L));

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);
        InputStream inputStream3 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(1000L, 2000L), inputStream1, inputStream2);
        when(dataExtractorFactory.newExtractor(1000L, 2000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(2000L, 2300L), inputStream3);
        when(dataExtractorFactory.newExtractor(2000L, 2300L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        DataExtractor.Result result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 2000L)));
        assertEquals(inputStream1, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 2000L)));
        assertEquals(inputStream2, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(2000L, 2300L)));
        assertEquals(inputStream3, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(2000L, 2300L)));
        assertThat(result.data().isPresent(), is(false));

        verify(dataExtractorFactory).newExtractor(1000L, 2300L);
        verify(dataExtractorFactory).newExtractor(1000L, 2000L);
        verify(dataExtractorFactory).newExtractor(2000L, 2300L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndAggs() throws IOException {
        chunkSpan = null;
        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(100_000L, 450_000L),
            new DataSummary(100_000L, 400_000L, randomFrom(0L, 2L, 10000L))
        );
        when(dataExtractorFactory.newExtractor(100_000L, 450_000L)).thenReturn(summaryExtractor);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100_000L, 450_000L, true, 200L));

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);

        // 200 * 1_000 == 200_000
        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(100_000L, 300_000L), inputStream1);
        when(dataExtractorFactory.newExtractor(100_000L, 300_000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(300_000L, 450_000L), inputStream2);
        when(dataExtractorFactory.newExtractor(300_000L, 450_000L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        DataExtractor.Result result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(100_000L, 300_000L)));
        assertEquals(inputStream1, result.data().get());
        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(300_000L, 450_000L)));
        assertEquals(inputStream2, result.data().get());
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(300_000L, 450_000L)));
        assertThat(result.data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(100_000L, 450_000L);
        verify(dataExtractorFactory).newExtractor(100_000L, 300_000L);
        verify(dataExtractorFactory).newExtractor(300_000L, 450_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndAggsAndNoData() throws IOException {
        chunkSpan = null;
        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(100L, 500L), new DataSummary(null, null, 0L));
        when(dataExtractorFactory.newExtractor(100L, 500L)).thenReturn(summaryExtractor);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100L, 500L, true, 200L));

        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(100L, 500L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndScrollSize1000() throws IOException {
        chunkSpan = null;
        scrollSize = 1000;

        // 300K millis * 1000 * 10 / 15K docs = 200000
        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(100000L, 450000L),
            new DataSummary(100000L, 400000L, 15000L)
        );
        when(dataExtractorFactory.newExtractor(100000L, 450000L)).thenReturn(summaryExtractor);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100000L, 450000L));

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(100_000L, 300_000L), inputStream1);
        when(dataExtractorFactory.newExtractor(100_000L, 300_000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(300_000L, 450_000L), inputStream2);
        when(dataExtractorFactory.newExtractor(300_000L, 450_000L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream2, extractor.next().data().get());
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(100000L, 450000L);
        verify(dataExtractorFactory).newExtractor(100000L, 300000L);
        verify(dataExtractorFactory).newExtractor(300000L, 450000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndScrollSize500() throws IOException {
        chunkSpan = null;
        scrollSize = 500;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100000L, 450000L));

        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(100000L, 450000L),
            new DataSummary(100000L, 400000L, 15000L)
        );
        when(dataExtractorFactory.newExtractor(100000L, 450000L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(100_000L, 200_000L), inputStream1);
        when(dataExtractorFactory.newExtractor(100000L, 200000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(200_000L, 300_000L), inputStream2);
        when(dataExtractorFactory.newExtractor(200000L, 300000L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream2, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));

        verify(dataExtractorFactory).newExtractor(100000L, 450000L);
        verify(dataExtractorFactory).newExtractor(100000L, 200000L);
        verify(dataExtractorFactory).newExtractor(200000L, 300000L);
    }

    public void testExtractionGivenAutoChunkIsLessThanMinChunk() throws IOException {
        chunkSpan = null;
        scrollSize = 1000;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100000L, 450000L));

        // 30K millis * 1000 * 10 / 150K docs = 2000 < min of 60K
        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(100000L, 450000L),
            new DataSummary(100000L, 400000L, 150000L)
        );
        when(dataExtractorFactory.newExtractor(100000L, 450000L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(100_000L, 160_000L), inputStream1);
        when(dataExtractorFactory.newExtractor(100000L, 160000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(160_000L, 220_000L), inputStream2);
        when(dataExtractorFactory.newExtractor(160000L, 220000L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream2, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));

        verify(dataExtractorFactory).newExtractor(100000L, 450000L);
        verify(dataExtractorFactory).newExtractor(100000L, 160000L);
        verify(dataExtractorFactory).newExtractor(160000L, 220000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndDataTimeSpreadIsZero() throws IOException {
        chunkSpan = null;
        scrollSize = 1000;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100L, 500L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(100L, 500L), new DataSummary(300L, 300L, 150000L));
        when(dataExtractorFactory.newExtractor(100L, 500L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(300L, 500L), inputStream1);
        when(dataExtractorFactory.newExtractor(300L, 500L)).thenReturn(subExtractor1);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(100L, 500L);
        verify(dataExtractorFactory).newExtractor(300L, 500L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndTotalTimeRangeSmallerThanChunk() throws IOException {
        chunkSpan = null;
        scrollSize = 1000;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1L, 101L));

        // 100 millis * 1000 * 10 / 10 docs = 100000
        InputStream inputStream1 = mock(InputStream.class);
        DataExtractor stubExtractor = new StubSubExtractor(new SearchInterval(1L, 101L), new DataSummary(1L, 101L, 10L), inputStream1);
        when(dataExtractorFactory.newExtractor(1L, 101L)).thenReturn(stubExtractor);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory, times(2)).newExtractor(1L, 101L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenAutoChunkAndIntermediateEmptySearchShouldReconfigure() throws IOException {
        chunkSpan = null;
        scrollSize = 500;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(100000L, 400000L));

        // 300K millis * 500 * 10 / 15K docs = 100000
        DataExtractor summaryExtractor = new StubSubExtractor(
            new SearchInterval(100000L, 400000L),
            new DataSummary(100000L, 400000L, 15000L)
        );
        when(dataExtractorFactory.newExtractor(100000L, 400000L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(100_000L, 200_000L), inputStream1);
        when(dataExtractorFactory.newExtractor(100000L, 200000L)).thenReturn(subExtractor1);

        // This one is empty
        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(200_000L, 300_000L));
        when(dataExtractorFactory.newExtractor(200000, 300000L)).thenReturn(subExtractor2);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));

        // Now we have: 200K millis * 500 * 10 / 5K docs = 200000
        InputStream inputStream2 = mock(InputStream.class);
        DataExtractor newExtractor = new StubSubExtractor(
            new SearchInterval(300000L, 400000L),
            new DataSummary(300000L, 400000L, 5000L),
            inputStream2
        );
        when(dataExtractorFactory.newExtractor(300000L, 400000L)).thenReturn(newExtractor);

        assertEquals(inputStream2, extractor.next().data().get());
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(100000L, 400000L);  // Initial summary
        verify(dataExtractorFactory).newExtractor(100000L, 200000L);  // Chunk 1
        verify(dataExtractorFactory).newExtractor(200000L, 300000L);  // Chunk 2 with no data
        verify(dataExtractorFactory, times(2)).newExtractor(300000L, 400000L);  // Reconfigure and new chunk
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testCancelGivenNextWasNeverCalled() {
        chunkSpan = TimeValue.timeValueSeconds(1);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));
        assertThat(extractor.hasNext(), is(true));
        extractor.cancel();
        assertThat(extractor.isCancelled(), is(true));
        assertThat(extractor.hasNext(), is(false));
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testCancelGivenCurrentSubExtractorHasMore() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(1000L, 2300L), new DataSummary(1000L, 2200L, 10L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(1000L, 2000L), inputStream1, inputStream2);
        when(dataExtractorFactory.newExtractor(1000L, 2000L)).thenReturn(subExtractor1);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());

        extractor.cancel();

        assertThat(extractor.isCancelled(), is(true));
        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream2, extractor.next().data().get());
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(1000L, 2300L);
        verify(dataExtractorFactory).newExtractor(1000L, 2000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testCancelGivenCurrentSubExtractorIsDone() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(1000L, 2300L), new DataSummary(1000L, 2200L, 10L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        InputStream inputStream1 = mock(InputStream.class);

        DataExtractor subExtractor1 = new StubSubExtractor(new SearchInterval(1000L, 3000L), inputStream1);
        when(dataExtractorFactory.newExtractor(1000L, 2000L)).thenReturn(subExtractor1);

        assertThat(extractor.hasNext(), is(true));
        assertEquals(inputStream1, extractor.next().data().get());

        extractor.cancel();

        assertThat(extractor.isCancelled(), is(true));
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(1000L, 2300L);
        verify(dataExtractorFactory).newExtractor(1000L, 2000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testDataSummaryRequestIsFailed() {
        chunkSpan = TimeValue.timeValueSeconds(2);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenThrow(
            new SearchPhaseExecutionException("search phase 1", "boom", List.of())
        );

        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);
    }

    public void testLinkedClusterStatesPropagateThroughChunkedExtractor() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        DataExtractor summaryExtractor = new StubSubExtractor(new SearchInterval(1000L, 2300L), new DataSummary(1000L, 2300L, 10L));
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        List<LinkedClusterState> clusterStates = List.of(
            new LinkedClusterState("remote_1", LinkedClusterState.Status.AVAILABLE, null, 50L)
        );

        InputStream inputStream1 = mock(InputStream.class);
        DataExtractor subExtractor1 = new StubSubExtractorWithClusterStates(new SearchInterval(1000L, 2000L), clusterStates, inputStream1);
        when(dataExtractorFactory.newExtractor(1000L, 2000L)).thenReturn(subExtractor1);

        DataExtractor subExtractor2 = new StubSubExtractor(new SearchInterval(2000L, 2300L));
        when(dataExtractorFactory.newExtractor(2000L, 2300L)).thenReturn(subExtractor2);

        DataExtractor.Result result = extractor.next();
        assertThat(result.data().isPresent(), is(true));
        assertThat(result.linkedClusterStates(), equalTo(clusterStates));

        // Advance past the empty sub-extractor results until we get the final empty result
        while (extractor.hasNext()) {
            result = extractor.next();
        }
        // The final empty result should still carry the last seen linked project states
        assertThat(result.linkedClusterStates(), equalTo(clusterStates));
    }

    public void testLinkedClusterStatesPropagateWhenSetUpChunkedSearchThrows() {
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createContext(1000L, 2300L));

        List<LinkedClusterState> skippedStates = List.of(new LinkedClusterState("remote_1", LinkedClusterState.Status.SKIPPED, null, 50L));
        DataExtractor summaryExtractor = new StubSummaryExtractorThrowingWithClusterStates(skippedStates);
        when(dataExtractorFactory.newExtractor(1000L, 2300L)).thenReturn(summaryExtractor);

        assertThat(extractor.hasNext(), is(true));
        expectThrows(ResourceNotFoundException.class, extractor::next);

        // Despite the failure, the skipped cluster states observed by the summary extractor
        // must be surfaced via getLinkedClusterStates() so that callers can update CCS stats.
        assertThat(extractor.getLinkedClusterStates(), equalTo(skippedStates));
    }

    public void testEsqlSummaryOnlyCycleShouldReturnTheSummaryClusterStates() throws IOException {
        chunkSpan = null;
        final long start = 1_000L;
        final long end = 5_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));
        List<LinkedClusterState> recovered = List.of(new LinkedClusterState("east", LinkedClusterState.Status.AVAILABLE, null, 0L));
        when(dataExtractorFactory.newExtractor(start, end)).thenReturn(
            new StubSummaryExtractorWithClusterStates(new DataSummary(null, null, 0L), recovered)
        );

        DataExtractor.Result result = extractor.next();

        assertThat(result.data().isPresent(), is(false));
        assertThat(result.linkedClusterStates(), equalTo(recovered));
    }

    public void testEsqlFailedChunkShouldReplaceEarlierAvailableClusterStates() {
        chunkSpan = null;
        final long start = 100_000L;
        final long end = 450_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));
        List<LinkedClusterState> available = List.of(new LinkedClusterState("east", LinkedClusterState.Status.AVAILABLE, null, 0L));
        List<LinkedClusterState> skipped = List.of(new LinkedClusterState("east", LinkedClusterState.Status.SKIPPED, null, 0L));
        DataExtractor summaryExtractor = new StubSummaryExtractorWithClusterStates(new DataSummary(100_000L, 400_000L, 3_000L), available);
        // The first extractor is the summary probe; any later one is a chunk query, which fails.
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenReturn(summaryExtractor)
            .thenReturn(new StubChunkExtractorThrowingWithClusterStates(skipped));

        expectThrows(ResourceNotFoundException.class, extractor::next);

        assertThat(extractor.getLinkedClusterStates(), equalTo(skipped));
    }

    public void testNoDataSummaryHasNoData() {
        DataSummary summary = new DataSummary(null, null, 0L);
        assertFalse(summary.hasData());
    }

    public void testExtractionGivenEsqlQueryAndAutoChunk() throws IOException {
        chunkSpan = null;
        DataSummary summary = new DataSummary(100_000L, 400_000L, 3_000L);

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(100_000L, 450_000L));

        InputStream inputStream1 = mock(InputStream.class);
        stubChunkWithSummary(100_000L, 450_000L, summary, inputStream1);

        assertNextStream(extractor, inputStream1);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(100_000L, 450_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndAutoChunkAtTargetRowCountShouldCoverDataSpread() throws IOException {
        chunkSpan = null;
        long targetRows = ChunkedDataExtractorEsqlSizing.DEFAULT_ESQL_CHUNK_DOCS;
        stubSummary(100_000L, 400_000L, new DataSummary(100_000L, 400_000L, targetRows));

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(100_000L, 400_000L));

        stubChunkWithSummary(100_000L, 400_000L, new DataSummary(100_000L, 400_000L, targetRows), mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(100_000L, 400_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndAutoChunkIsLessThanMinChunk() throws IOException {
        chunkSpan = null;
        stubSummary(100_000L, 450_000L, new DataSummary(100_000L, 400_000L, 150_000L));

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(100_000L, 450_000L));

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);
        stubChunk(100_000L, 160_000L, inputStream1);
        stubChunk(160_000L, 220_000L, inputStream2);

        assertNextStream(extractor, inputStream1);
        assertNextStream(extractor, inputStream2);
        assertThat(extractor.hasNext(), is(true));

        verify(dataExtractorFactory).newExtractor(100_000L, 450_000L);
        verify(dataExtractorFactory).newExtractor(100_000L, 160_000L);
        verify(dataExtractorFactory).newExtractor(160_000L, 220_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndAutoChunkAndDataTimeSpreadIsZero() throws IOException {
        chunkSpan = null;
        final long start = 300_000L;
        final long end = 500_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));

        InputStream inputStream1 = mock(InputStream.class);
        stubChunkWithSummary(start, end, new DataSummary(start, start, 150_000L), inputStream1);

        assertNextStream(extractor, inputStream1);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndSpecifiedChunk() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        final long start = 1_000L;
        final long end = 2_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));

        InputStream inputStream1 = mock(InputStream.class);
        stubChunkWithSummary(start, end, new DataSummary(start, end, 10L), inputStream1);

        assertNextStream(extractor, inputStream1);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndNoData() throws IOException {
        chunkSpan = null;
        final long start = 1_000L;
        final long end = 5_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));

        stubSummary(start, end, new DataSummary(null, null, 0L));

        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));

        verify(dataExtractorFactory).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndSummaryEarliestTimeBeforeStart() throws IOException {
        chunkSpan = null;
        final long start = 3_600_000L;
        final long end = 7_200_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));

        InputStream inputStream1 = mock(InputStream.class);
        stubChunkWithSummary(start, end, new DataSummary(0L, 3_700_000L, 1L), inputStream1);

        assertNextStream(extractor, inputStream1);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlRawQueryWithUnalignedStartShouldChunkContiguouslyFromStart() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(2);
        // A raw resume start (latest posted row + 1) is not on a time bucket boundary and must not be floored.
        final long start = 1_234L;
        final long end = 5_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createRawEsqlContext(start, end));

        InputStream inputStream1 = mock(InputStream.class);
        InputStream inputStream2 = mock(InputStream.class);
        // The summary MIN lies inside the window; flooring it to the time bucket (1_000) would rewind the first chunk.
        stubSummary(start, end, new DataSummary(1_300L, 4_900L, 10L));
        stubChunk(1_300L, 3_300L, inputStream1);
        stubChunk(3_300L, end, inputStream2);

        assertNextStream(extractor, inputStream1);
        assertNextStream(extractor, inputStream2);
        assertNoMoreData(extractor);

        InOrder inOrder = Mockito.inOrder(dataExtractorFactory);
        inOrder.verify(dataExtractorFactory).newExtractor(start, end);
        inOrder.verify(dataExtractorFactory).newExtractor(1_300L, 3_300L);
        inOrder.verify(dataExtractorFactory).newExtractor(3_300L, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlRawTruncatedChunkShouldShrinkBelowOneTimeBucket() throws IOException {
        // A raw chunk is not bound to the bucket grid, so a truncated 1.5s chunk retries with half its length (0.75s).
        final long end = 3_000L;
        chunkSpan = TimeValue.timeValueMillis(1_500L);
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createRawEsqlContext(0L, end));
        InputStream shrunkStream = mock(InputStream.class);
        InputStream secondStream = mock(InputStream.class);
        InputStream thirdStream = mock(InputStream.class);
        stubSummary(0L, end, new DataSummary(0L, end - 1, 2_000L));
        stubTruncatedChunk(0L, 1_500L, EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        stubTruncatedChunk(0L, 750L, 500L, shrunkStream);
        // The next chunk keeps the shrunk span; the sparse result then regrows the span back to the initial 1.5s..
        stubTruncatedChunk(750L, 1_500L, 100L, secondStream);
        stubTruncatedChunk(1_500L, end, 100L, thirdStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(shrunkStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(secondStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(thirdStream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.empty()));
    }

    public void testEsqlWindowShouldAlignToDescribeInterval() throws IOException {
        final long timeBucket = 60_000L;
        final long alignedStart = 120_000L;
        final long alignedEnd = 300_000L;
        ChunkedDataExtractorContext context = createEsqlContext(125_000L, 305_000L, timeBucket);
        assertThat(context.start(), equalTo(alignedStart));
        assertThat(context.end(), equalTo(alignedEnd));

        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, context);

        stubChunkWithSummary(alignedStart, alignedEnd, new DataSummary(alignedStart, alignedEnd, 10L), mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();

        verify(dataExtractorFactory, times(2)).newExtractor(alignedStart, alignedEnd);
    }

    public void testEsqlChunkSpanShouldBeAMultipleOfTimeBucket() throws IOException {
        final long timeBucket = 60_000L;
        final long start = 0L;
        final long end = 600_000L;
        chunkSpan = null;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end, timeBucket));

        // timeSpread=500_000, totalHits=750 -> raw span=1_333_333, capped by context.end()=600_000
        stubSummary(start, end, new DataSummary(start, 500_000L, 750L));
        stubChunkWithSummary(start, end, new DataSummary(start, 500_000L, 750L), mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();

        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
    }

    public void testSummaryEarliestAheadOfWindowStartShouldAdvanceCurrentStart() throws IOException {
        final long timeBucket = 60_000L;
        final long start = 0L;
        final long end = 960_000L;
        chunkSpan = null;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end, timeBucket));

        // earliest=480_000 ahead of start=0; chunk end caps at context.end()=960_000.
        stubSummary(start, end, new DataSummary(480_000L, 540_000L, 1L));
        stubChunk(480_000L, end, mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();

        verify(dataExtractorFactory).newExtractor(480_000L, end);
        // the only newExtractor(start, end) call is the summary probe
        verify(dataExtractorFactory, times(1)).newExtractor(start, end);
    }

    public void testSummaryEarliestBehindWindowStartShouldNotRewindCurrentStart() throws IOException {
        final long timeBucket = 60_000L;
        final long start = 180_000L;
        final long end = 600_000L;
        chunkSpan = null;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end, timeBucket));

        // earliest=60_000 behind start=180_000; auto chunk span is 300_000 ms at 2_000 hits.
        stubSummary(start, end, new DataSummary(60_000L, 180_000L, 2_000L));
        stubChunk(start, 480_000L, mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();

        verify(dataExtractorFactory).newExtractor(start, 480_000L);
        verify(dataExtractorFactory, times(0)).newExtractor(60_000L, 300_000L);
    }

    public void testGroupedRowsShouldNotBeSplitAcrossChunks() throws IOException {
        chunkSpan = TimeValue.timeValueMillis(90_000L);
        final long timeBucket = 60_000L;
        final long start = 0L;
        final long end = 300_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end, timeBucket));

        stubSummary(start, end, new DataSummary(start, end, 10L));
        stubChunk(start, 120_000L, mock(InputStream.class));
        stubChunk(120_000L, 240_000L, mock(InputStream.class));
        stubChunk(240_000L, end, mock(InputStream.class));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();
        extractor.next();
        extractor.next();

        verify(dataExtractorFactory).newExtractor(start, 120_000L);
        verify(dataExtractorFactory).newExtractor(120_000L, 240_000L);
        verify(dataExtractorFactory).newExtractor(240_000L, end);
    }

    public void testExtractionGivenEsqlQueryAndAutoChunkAndTotalTimeRangeSmallerThanChunk() throws IOException {
        chunkSpan = null;
        final long start = 1_000L;
        final long end = 11_000L;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(start, end));

        InputStream inputStream1 = mock(InputStream.class);
        stubChunkWithSummary(start, end, new DataSummary(start, end, 10L), inputStream1);

        assertNextStream(extractor, inputStream1);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testExtractionGivenEsqlQueryAndIntermediateEmptySearchShouldReconfigure() throws IOException {
        chunkSpan = null;
        DataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(100_000L, 400_000L));

        stubSummary(100_000L, 400_000L, new DataSummary(100_000L, 400_000L, 6_000L));
        InputStream inputStream1 = mock(InputStream.class);
        stubChunk(100_000L, 350_000L, inputStream1);
        stubChunk(350_000L, 400_000L);

        assertNextStream(extractor, inputStream1);
        assertThat(extractor.hasNext(), is(true));

        InputStream inputStream2 = mock(InputStream.class);
        stubChunkWithSummary(350_000L, 400_000L, new DataSummary(350_000L, 400_000L, 2_000L), inputStream2);

        assertNextStream(extractor, inputStream2);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory).newExtractor(100_000L, 400_000L);
        verify(dataExtractorFactory).newExtractor(100_000L, 350_000L);
        verify(dataExtractorFactory).newExtractor(350_000L, 400_000L);
        verify(dataExtractorFactory, times(1)).newExtractor(350_000L, 400_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    private ChunkedDataExtractorContext createContext(long start, long end) {
        return createContext(start, end, false, null, false);
    }

    private ChunkedDataExtractorContext createContext(long start, long end, boolean hasAggregations, Long histogramInterval) {
        return createContext(start, end, hasAggregations, histogramInterval, false);
    }

    private ChunkedDataExtractorContext createRawEsqlContext(long start, long end) {
        // Raw rows keep source timestamps, so the factory gives them the identity aligner.
        ChunkedDataExtractorContext.TimeAligner timeAligner = ChunkedDataExtractorFactory.newIdentityTimeAligner();
        return new ChunkedDataExtractorContext(jobId, scrollSize, start, end, chunkSpan, timeAligner, false, null, true, 0L);
    }

    private ChunkedDataExtractorContext createEsqlContext(long start, long end) {
        return createEsqlContext(start, end, ESQL_TIME_BUCKET_MILLIS);
    }

    private ChunkedDataExtractorContext createEsqlContext(long start, long end, long timeBucketMillis) {
        return createEsqlContext(start, end, timeBucketMillis, 0L);
    }

    private ChunkedDataExtractorContext createEsqlContext(long start, long end, long timeBucketMillis, long singleChunkSpan) {
        ChunkedDataExtractorContext.TimeAligner timeAligner = ChunkedDataExtractorFactory.newIntervalTimeAligner(timeBucketMillis);
        return new ChunkedDataExtractorContext(
            jobId,
            scrollSize,
            timeAligner.alignToFloor(start),
            timeAligner.alignToFloor(end),
            chunkSpan,
            timeAligner,
            false,
            null,
            true,
            singleChunkSpan
        );
    }

    private ChunkedDataExtractorContext createContext(
        long start,
        long end,
        boolean hasAggregations,
        Long histogramInterval,
        boolean hasEsqlQuery
    ) {
        return new ChunkedDataExtractorContext(
            jobId,
            scrollSize,
            start,
            end,
            chunkSpan,
            ChunkedDataExtractorFactory.newIdentityTimeAligner(),
            hasAggregations,
            histogramInterval,
            hasEsqlQuery,
            0L
        );
    }

    public void testEsqlTruncatedChunkShouldStopShrinkingAtTimeBucketFloor() throws IOException {
        long[] lengths = shrinkLengths(ChunkedDataExtractorEsqlSizing.MAX_ESQL_SHRINK_ATTEMPTS, ESQL_TIME_BUCKET_MILLIS);
        long chunkEnd = lengths[0];
        long windowEnd = esqlWindowSpanMillis();
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        List<InputStream> streams = new ArrayList<>();
        long truncated = EsqlDataExtractor.INJECTED_ROW_LIMIT;
        for (long end : lengths) {
            InputStream stream = mock(InputStream.class);
            streams.add(stream);
            stubTruncatedChunk(0L, end, truncated, stream);
        }

        DataExtractor.Result result = extractor.next();

        assertThat(result.rowCount(), equalTo(truncated));
        assertThat(result.data().orElseThrow(), equalTo(streams.get(streams.size() - 1)));
        long floorEnd = lengths[lengths.length - 1];
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, floorEnd))));
        for (int i = 0; i < streams.size() - 1; i++) {
            verify(streams.get(i)).close();
        }
    }

    public void testEsqlTruncatedChunkDrainedToEndShouldQueryEachWindowOnce() throws IOException {
        int truncationsBeforeComplete = 1;
        long completeSpan = ESQL_TIME_BUCKET_MILLIS * 16;
        long[] lengths = shrinkLengths(truncationsBeforeComplete, completeSpan);
        chunkSpan = TimeValue.timeValueMillis(lengths[0]);
        long windowEnd = lengths[0] * 2;
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        Map<String, Integer> extractionCalls = new HashMap<>();
        stubEsqlExtractorFreshPerCall(extractionCalls, windowEnd, lengths);

        List<SearchInterval> emittedWithData = new ArrayList<>();
        while (extractor.hasNext()) {
            DataExtractor.Result result = extractor.next();
            if (result.data().isPresent()) {
                emittedWithData.add(result.searchInterval());
            }
        }

        extractionCalls.forEach((key, count) -> assertThat("duplicate factory call for " + key, count, equalTo(1)));
        verify(dataExtractorFactory, times(1)).newExtractor(0L, windowEnd);
        verify(dataExtractorFactory, times(1)).newExtractor(0L, lengths[0]);
        verify(dataExtractorFactory, times(1)).newExtractor(0L, lengths[1]);

        assertThat(emittedWithData.isEmpty(), is(false));
        long coveredStart = emittedWithData.get(0).startMs();
        long coveredEnd = emittedWithData.get(emittedWithData.size() - 1).endMs();
        assertThat(coveredStart, equalTo(0L));
        assertThat(coveredEnd, equalTo(windowEnd));
        for (int i = 1; i < emittedWithData.size(); i++) {
            SearchInterval previous = emittedWithData.get(i - 1);
            SearchInterval current = emittedWithData.get(i);
            assertThat(
                "emitted intervals overlap or leave a gap",
                previous.endMs() <= current.startMs() && current.startMs() < current.endMs(),
                is(true)
            );
        }
    }

    public void testEsqlTruncatedChunkShouldShrinkRepeatedlyUntilComplete() throws IOException {
        int truncationsBeforeComplete = 3;
        long completeSpan = ESQL_TIME_BUCKET_MILLIS * 16;
        long[] lengths = shrinkLengths(truncationsBeforeComplete, completeSpan);
        chunkSpan = TimeValue.timeValueMillis(lengths[0]);
        long windowEnd = lengths[0] * 2;
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 50_000L));
        List<InputStream> truncatedStreams = new ArrayList<>();
        for (int i = 0; i < lengths.length - 1; i++) {
            InputStream stream = mock(InputStream.class);
            truncatedStreams.add(stream);
            stubTruncatedChunk(0L, lengths[i], EsqlDataExtractor.INJECTED_ROW_LIMIT, stream);
        }
        InputStream completeStream = mock(InputStream.class);
        stubTruncatedChunk(0L, lengths[lengths.length - 1], 500L, completeStream);

        DataExtractor.Result result = extractor.next();

        assertThat(result.rowCount(), equalTo(500L));
        assertThat(result.data().orElseThrow(), equalTo(completeStream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.empty()));
        for (InputStream stream : truncatedStreams) {
            verify(stream).close();
        }
    }

    public void testEsqlTruncatedChunkShouldMarkWindowIncompleteAfterMaxShrinkAttempts() throws IOException {
        // The window is wide enough that the interval is still above the time bucket after every allowed shrink, so
        // only the attempt cap stops the shrinking.
        long[] lengths = shrinkLengths(ChunkedDataExtractorEsqlSizing.MAX_ESQL_SHRINK_ATTEMPTS, 2 * ESQL_TIME_BUCKET_MILLIS);
        long windowLength = 2 * lengths[0];
        chunkSpan = TimeValue.timeValueMillis(lengths[0]);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowLength));
        stubSummary(0L, windowLength, new DataSummary(0L, windowLength - 1, 1_000_000L));
        List<InputStream> streams = new ArrayList<>();
        for (long length : lengths) {
            InputStream stream = mock(InputStream.class);
            streams.add(stream);
            stubTruncatedChunk(0L, length, EsqlDataExtractor.INJECTED_ROW_LIMIT, stream);
        }

        DataExtractor.Result result = extractor.next();

        long lastLength = lengths[lengths.length - 1];
        assertThat(lastLength > ESQL_TIME_BUCKET_MILLIS, is(true));
        assertThat(result.data().orElseThrow(), equalTo(streams.get(streams.size() - 1)));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, lastLength))));
        // one initial query plus every allowed shrink, and no further attempt
        verify(dataExtractorFactory, times(lengths.length)).newExtractor(eq(0L), lt(windowLength));
        for (int i = 0; i < streams.size() - 1; i++) {
            verify(streams.get(i)).close();
        }
    }

    public void testEsqlShrinkAttemptsShouldResetForTheNextChunk() throws IOException {
        // The first chunk uses every allowed shrink; the second chunk keeps the carried span (no regrow) and may shrink again after reset.
        long[] lengths = shrinkLengths(ChunkedDataExtractorEsqlSizing.MAX_ESQL_SHRINK_ATTEMPTS, ESQL_TIME_BUCKET_MILLIS);
        long chunkLength = lengths[0];
        long firstChunkEnd = 1_000L;
        long secondChunkEnd = 2_000L;
        chunkSpan = TimeValue.timeValueMillis(chunkLength);
        long windowEnd = chunkLength + firstChunkEnd;
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 1_000_000L));
        for (int i = 0; i < lengths.length - 1; i++) {
            stubTruncatedChunk(0L, lengths[i], EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        }
        InputStream firstChunkStream = mock(InputStream.class);
        stubTruncatedChunk(0L, firstChunkEnd, 500L, firstChunkStream);
        InputStream secondChunkStream = mock(InputStream.class);
        stubTruncatedChunk(firstChunkEnd, secondChunkEnd, 500L, secondChunkStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(firstChunkStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(secondChunkStream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.empty()));
    }

    public void testEsqlShrunkSpanShouldCarryForwardToNextChunk() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        InputStream firstStream = mock(InputStream.class);
        InputStream secondStream = mock(InputStream.class);
        InputStream thirdStream = mock(InputStream.class);
        stubTruncatedChunk(0L, chunkEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, firstStream);
        stubTruncatedChunk(0L, shrunkEnd, 2_500L, secondStream);
        stubTruncatedChunk(shrunkEnd, chunkEnd, 100L, thirdStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(secondStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(thirdStream));
        verify(dataExtractorFactory).newExtractor(shrunkEnd, chunkEnd);
        verify(firstStream).close();
    }

    public void testEsqlSparseChunkWithoutShrinkShouldRegrowChunkSpan() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        long regrownChunkEnd = esqlRegrownChunkEnd(chunkEnd, 100L);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        InputStream firstStream = mock(InputStream.class);
        InputStream secondStream = mock(InputStream.class);
        InputStream thirdStream = mock(InputStream.class);
        stubTruncatedChunk(0L, chunkEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        stubTruncatedChunk(0L, shrunkEnd, 500L, firstStream);
        stubTruncatedChunk(shrunkEnd, chunkEnd, 100L, secondStream);
        stubTruncatedChunk(chunkEnd, regrownChunkEnd, 50L, thirdStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(firstStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(secondStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(thirdStream));
        verify(dataExtractorFactory).newExtractor(chunkEnd, regrownChunkEnd);
    }

    public void testEsqlSparseChunkAfterShrinkShouldNotRegrowChunkSpan() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        InputStream firstStream = mock(InputStream.class);
        InputStream secondStream = mock(InputStream.class);
        stubTruncatedChunk(0L, chunkEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        stubTruncatedChunk(0L, shrunkEnd, 500L, firstStream);
        stubTruncatedChunk(shrunkEnd, chunkEnd, 100L, secondStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(firstStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(secondStream));
        verify(dataExtractorFactory).newExtractor(shrunkEnd, chunkEnd);
    }

    public void testTwoTruncatedChunksWithCompleteBetweenShouldSpanIncompleteInterval() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(1);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, 5_000L));
        stubSummary(0L, 5_000L, new DataSummary(0L, 4_999L, 10_000L));
        InputStream floorStream = mock(InputStream.class);
        InputStream middleStream = mock(InputStream.class);
        InputStream lastFloorStream = mock(InputStream.class);
        long truncated = EsqlDataExtractor.INJECTED_ROW_LIMIT;
        stubTruncatedChunk(0L, 1_000L, truncated, floorStream);
        stubTruncatedChunk(1_000L, 2_000L, 500L, middleStream);
        stubTruncatedChunk(2_000L, 3_000L, truncated, lastFloorStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(floorStream));
        assertThat(extractor.next().data().orElseThrow(), equalTo(middleStream));
        extractor.next();
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, 3_000L))));
    }

    public void testEsqlShrunkEmptyResultShouldAdvanceWithoutGap() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        InputStream truncatedStream = mock(InputStream.class);
        InputStream completeStream = mock(InputStream.class);
        stubTruncatedChunk(0L, chunkEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, truncatedStream);
        when(dataExtractorFactory.newExtractor(0L, shrunkEnd)).thenReturn(new StubSubExtractor(new SearchInterval(0L, shrunkEnd)));
        stubTruncatedChunk(shrunkEnd, chunkEnd, 500L, completeStream);

        assertThat(extractor.next().data().orElseThrow(), equalTo(completeStream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.empty()));
        verify(truncatedStream).close();
        verify(dataExtractorFactory).newExtractor(shrunkEnd, chunkEnd);
    }

    public void testEsqlWindowWithinSingleChunkSpanShouldSkipSummaryAndQueryOnce() throws IOException {
        chunkSpan = null;
        long start = 100_000L;
        long end = 400_000L;
        DataExtractor extractor = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(start, end, ESQL_TIME_BUCKET_MILLIS, 300_000L)
        );
        InputStream stream = mock(InputStream.class);
        // A summary-less stub: a getSummary() call would return null and fail the extractor.
        stubChunk(start, end, stream);

        assertNextStream(extractor, stream);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(1)).newExtractor(start, end);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlWindowWithinSingleChunkSpanShouldHonorManualChunkSpanWithoutSummary() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(100);
        long start = 0L;
        long end = 300_000L;
        DataExtractor extractor = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(start, end, ESQL_TIME_BUCKET_MILLIS, 300_000L)
        );
        InputStream first = mock(InputStream.class);
        InputStream second = mock(InputStream.class);
        InputStream third = mock(InputStream.class);
        stubChunk(0L, 100_000L, first);
        stubChunk(100_000L, 200_000L, second);
        stubChunk(200_000L, 300_000L, third);

        assertNextStream(extractor, first);
        assertNextStream(extractor, second);
        assertNextStream(extractor, third);
        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(1)).newExtractor(0L, 100_000L);
        verify(dataExtractorFactory, times(1)).newExtractor(100_000L, 200_000L);
        verify(dataExtractorFactory, times(1)).newExtractor(200_000L, 300_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlWindowEmptyWithinSingleChunkSpanShouldFinishWithoutFurtherQueries() throws IOException {
        chunkSpan = null;
        DataExtractor extractor = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(0L, 60_000L, ESQL_TIME_BUCKET_MILLIS, 60_000L)
        );
        stubChunk(0L, 60_000L);

        assertNoMoreData(extractor);

        verify(dataExtractorFactory, times(1)).newExtractor(0L, 60_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlConsecutiveWindowsOnlyFirstLongerThanSingleChunkSpanShouldUseSummary() throws IOException {
        chunkSpan = TimeValue.timeValueSeconds(120);
        long singleChunkSpan = 60_000L;
        // First cycle after lookback: window (120s) > frequency (60s) goes through the summary path (2 queries).
        InputStream firstStream = mock(InputStream.class);
        stubChunkWithSummary(0L, 120_000L, new DataSummary(0L, 120_000L, 10L), firstStream);
        DataExtractor first = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(0L, 120_000L, ESQL_TIME_BUCKET_MILLIS, singleChunkSpan)
        );
        assertNextStream(first, firstStream);
        assertNoMoreData(first);
        verify(dataExtractorFactory, times(2)).newExtractor(0L, 120_000L);

        // Steady state: window == frequency == singleChunkSpan, one extractor and no summary (1 query).
        InputStream secondStream = mock(InputStream.class);
        stubChunk(120_000L, 180_000L, secondStream);
        DataExtractor second = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(120_000L, 180_000L, ESQL_TIME_BUCKET_MILLIS, singleChunkSpan)
        );
        assertNextStream(second, secondStream);
        assertNoMoreData(second);
        verify(dataExtractorFactory, times(1)).newExtractor(120_000L, 180_000L);
        Mockito.verifyNoMoreInteractions(Mockito.ignoreStubs(dataExtractorFactory));
    }

    public void testEsqlTruncatedWindowWithinSingleChunkSpanShouldStillShrink() throws IOException {
        chunkSpan = null;
        long windowEnd = 64_000L;
        long shrunkEnd = windowEnd / ChunkedDataExtractorEsqlSizing.CHUNK_HEADROOM_FACTOR;
        DataExtractor extractor = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(0L, windowEnd, ESQL_TIME_BUCKET_MILLIS, windowEnd)
        );
        InputStream truncatedStream = mock(InputStream.class);
        InputStream completeStream = mock(InputStream.class);
        stubTruncatedChunk(0L, windowEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, truncatedStream);
        stubTruncatedChunk(0L, shrunkEnd, 500L, completeStream);

        DataExtractor.Result result = extractor.next();

        assertThat(result.data().orElseThrow(), equalTo(completeStream));
        assertThat(result.rowCount(), equalTo(500L));
        verify(truncatedStream).close();
        verify(dataExtractorFactory, times(1)).newExtractor(0L, windowEnd);
        verify(dataExtractorFactory, times(1)).newExtractor(0L, shrunkEnd);
    }

    public void testChunkAtEffectiveCapBelowInjectedLimitShouldBeTreatedAsTruncated() throws IOException {
        long cap = 2_000L;
        when(dataExtractorFactory.esqlRowLimit()).thenReturn(cap);
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 3_000L));
        InputStream truncatedStream = mock(InputStream.class);
        InputStream completeStream = mock(InputStream.class);
        // 2,000 rows is below the injected 10,000, but equals the lowered ES|QL cap, so rows beyond it were dropped.
        stubTruncatedChunk(0L, chunkEnd, cap, truncatedStream);
        stubTruncatedChunk(0L, shrunkEnd, 500L, completeStream);

        DataExtractor.Result result = extractor.next();

        assertThat(result.data().orElseThrow(), equalTo(completeStream));
        verify(truncatedStream).close();
        verify(dataExtractorFactory).newExtractor(0L, shrunkEnd);
    }

    public void testChunkAtEffectiveCapInUnshrinkableWindowShouldMarkWindowIncomplete() throws IOException {
        long cap = 2_000L;
        when(dataExtractorFactory.esqlRowLimit()).thenReturn(cap);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, 1_000L));
        when(dataExtractorFactory.newExtractor(0L, 1_000L)).thenReturn(
            new StubSubExtractor(new SearchInterval(0L, 1_000L), new DataSummary(0L, 0L, 3_000L)),
            new StubSubExtractor(new SearchInterval(0L, 1_000L), cap, mock(InputStream.class))
        );

        extractor.next();

        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, 1_000L))));
    }

    public void testEsqlWindowLargerThanSingleChunkSpanShouldStillRequestSummary() throws IOException {
        chunkSpan = null;
        long start = 100_000L;
        long end = 450_000L;
        DataExtractor extractor = new ChunkedDataExtractor(
            dataExtractorFactory,
            createEsqlContext(start, end, ESQL_TIME_BUCKET_MILLIS, 300_000L)
        );
        InputStream stream = mock(InputStream.class);
        stubChunkWithSummary(start, end, new DataSummary(100_000L, 400_000L, 3_000L), stream);

        assertNextStream(extractor, stream);
        assertNoMoreData(extractor);

        // One extractor for the summary, one for the chunk.
        verify(dataExtractorFactory, times(2)).newExtractor(start, end);
    }

    public void testEsqlCompleteResultBelowInjectedLimitShouldBeAcceptedWithoutRetry() throws IOException {
        // Only the injected LIMIT truncates a result, so 1,000 to 9,999 rows are complete and must not be re-queried smaller.
        long rowCount = randomLongBetween(1_000L, EsqlDataExtractor.INJECTED_ROW_LIMIT - 1);
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 3_000L));
        InputStream stream = mock(InputStream.class);
        stubTruncatedChunk(0L, chunkEnd, rowCount, stream);

        DataExtractor.Result result = extractor.next();

        assertThat(result.rowCount(), equalTo(rowCount));
        assertThat(result.data().orElseThrow(), equalTo(stream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.empty()));
        verify(stream, never()).close();
        verify(dataExtractorFactory, never()).newExtractor(eq(0L), lt(chunkEnd));
    }

    public void testEsqlChunkAtCapInUnshrinkableWindowShouldMarkWindowIncomplete() throws IOException {
        // Window equals exactly one time bucket, so the real aligner cannot shrink it any further.
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, 1_000L));
        when(dataExtractorFactory.newExtractor(0L, 1_000L)).thenReturn(
            new StubSubExtractor(new SearchInterval(0L, 1_000L), new DataSummary(0L, 0L, 10_000L)),
            new StubSubExtractor(new SearchInterval(0L, 1_000L), 10_000L, mock(InputStream.class))
        );

        extractor.next();

        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, 1_000L))));
    }

    private void stubSummary(long start, long end, DataSummary summary) {
        when(dataExtractorFactory.newExtractor(start, end)).thenReturn(new StubSubExtractor(new SearchInterval(start, end), summary));
    }

    private void stubChunk(long start, long end, InputStream... streams) {
        when(dataExtractorFactory.newExtractor(start, end)).thenReturn(new StubSubExtractor(new SearchInterval(start, end), streams));
    }

    private void stubChunkWithSummary(long start, long end, DataSummary summary, InputStream... streams) {
        when(dataExtractorFactory.newExtractor(start, end)).thenReturn(
            new StubSubExtractor(new SearchInterval(start, end), summary, streams)
        );
    }

    private void assertNextStream(DataExtractor extractor, InputStream expected) throws IOException {
        assertThat(extractor.hasNext(), is(true));
        assertEquals(expected, extractor.next().data().get());
    }

    private void assertNoMoreData(DataExtractor extractor) throws IOException {
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));
    }

    public void testTruncatedChunkCancelledDuringNextShouldNotShrink() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        InputStream stream = mock(InputStream.class);
        // cancel() lands while the delegate's next() is in flight, which then returns a truncated result
        when(dataExtractorFactory.newExtractor(0L, chunkEnd)).thenReturn(
            new StubSubExtractor(new SearchInterval(0L, chunkEnd), EsqlDataExtractor.INJECTED_ROW_LIMIT, stream) {
                @Override
                public Result next() {
                    extractor.cancel();
                    return super.next();
                }
            }
        );

        DataExtractor.Result result = extractor.next();

        assertThat(result.data().orElseThrow(), equalTo(stream));
        assertThat(extractor.getIncompleteSearchInterval(), equalTo(Optional.of(new SearchInterval(0L, chunkEnd))));
        verify(dataExtractorFactory, never()).newExtractor(eq(0L), lt(chunkEnd));
    }

    public void testCancelDuringShrinkReplacementShouldCancelReplacement() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        stubTruncatedChunk(0L, chunkEnd, EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        AtomicBoolean replacementCancelled = new AtomicBoolean();
        StubSubExtractor replacement = new StubSubExtractor(new SearchInterval(0L, shrunkEnd), 500L, mock(InputStream.class)) {
            @Override
            public void cancel() {
                replacementCancelled.set(true);
            }
        };
        // cancel() lands after the shrink decided to retry but before the replacement delegate is installed, so it can only
        // reach the old delegate
        when(dataExtractorFactory.newExtractor(0L, shrunkEnd)).thenAnswer(invocation -> {
            extractor.cancel();
            return replacement;
        });

        extractor.next();

        assertThat(replacementCancelled.get(), is(true));
    }

    public void testCancelDuringChunkCreationShouldCancelNewChunk() throws IOException {
        long chunkEnd = esqlChunkSpanMillis();
        long windowEnd = esqlWindowSpanMillis();
        chunkSpan = TimeValue.timeValueMillis(chunkEnd);
        ChunkedDataExtractor extractor = new ChunkedDataExtractor(dataExtractorFactory, createEsqlContext(0L, windowEnd));
        stubSummary(0L, windowEnd, new DataSummary(0L, windowEnd - 1, 2_000L));
        AtomicBoolean chunkCancelled = new AtomicBoolean();
        StubSubExtractor chunk = new StubSubExtractor(new SearchInterval(0L, chunkEnd), 50L, mock(InputStream.class)) {
            @Override
            public void cancel() {
                chunkCancelled.set(true);
            }
        };
        // cancel() lands before the first chunk delegate is installed, so there is no delegate for it to reach
        when(dataExtractorFactory.newExtractor(0L, chunkEnd)).thenAnswer(invocation -> {
            extractor.cancel();
            return chunk;
        });

        extractor.next();

        assertThat(chunkCancelled.get(), is(true));
    }

    private void stubTruncatedChunk(long start, long end, long rowCount, InputStream stream) {
        when(dataExtractorFactory.newExtractor(start, end)).thenReturn(
            new StubSubExtractor(new SearchInterval(start, end), rowCount, stream)
        );
    }

    private void stubEsqlExtractorFreshPerCall(Map<String, Integer> extractionCalls, long windowEnd, long[] lengths) {
        when(dataExtractorFactory.newExtractor(anyLong(), anyLong())).thenAnswer(invocation -> {
            long start = invocation.getArgument(0);
            long end = invocation.getArgument(1);
            extractionCalls.merge(start + ":" + end, 1, Integer::sum);
            return freshEsqlSubExtractor(start, end, windowEnd, lengths);
        });
    }

    private StubSubExtractor freshEsqlSubExtractor(long start, long end, long windowEnd, long[] lengths) {
        if (start == 0L && end == windowEnd) {
            return new StubSubExtractor(new SearchInterval(start, end), new DataSummary(0L, windowEnd - 1, 50_000L));
        }
        if (start == 0L && end == lengths[0]) {
            return new StubSubExtractor(new SearchInterval(start, end), EsqlDataExtractor.INJECTED_ROW_LIMIT, mock(InputStream.class));
        }
        if (start == 0L && end == lengths[1]) {
            return new StubSubExtractor(new SearchInterval(start, end), 500L, mock(InputStream.class));
        }
        if (start >= lengths[1] && end <= windowEnd) {
            return new StubSubExtractor(new SearchInterval(start, end), 100L, mock(InputStream.class));
        }
        throw new AssertionError("unexpected extractor window [" + start + ", " + end + ")");
    }

    private static long esqlChunkSpanMillis() {
        long span = ESQL_TIME_BUCKET_MILLIS;
        for (int i = 0; i < ChunkedDataExtractorEsqlSizing.MAX_ESQL_SHRINK_ATTEMPTS; i++) {
            span = Math.multiplyExact(span, ChunkedDataExtractorEsqlSizing.CHUNK_HEADROOM_FACTOR);
        }
        return span;
    }

    private static long esqlWindowSpanMillis() {
        return Math.multiplyExact(esqlChunkSpanMillis(), ChunkedDataExtractorEsqlSizing.CHUNK_HEADROOM_FACTOR);
    }

    private static long esqlShrunkChunkEnd(long chunkEnd) {
        return chunkEnd / ChunkedDataExtractorEsqlSizing.CHUNK_HEADROOM_FACTOR;
    }

    private static long esqlRegrownChunkEnd(long chunkEnd, long completeRowCount) {
        long shrunkEnd = esqlShrunkChunkEnd(chunkEnd);
        long targetDocs = ChunkedDataExtractorEsqlSizing.DEFAULT_ESQL_CHUNK_DOCS;
        long scaled = (shrunkEnd * targetDocs) / completeRowCount;
        ChunkedDataExtractorContext.TimeAligner aligner = ChunkedDataExtractorFactory.newIntervalTimeAligner(ESQL_TIME_BUCKET_MILLIS);
        long regrownSpan = aligner.alignToCeil(Math.min(chunkEnd, scaled));
        return chunkEnd + regrownSpan;
    }

    /**
     * Interval lengths of an ES|QL chunk that is truncated and shrunk {@code shrinks} times: the first entry is the initial
     * chunk and every further one the result of a shrink (each divides the interval by {@link
     * ChunkedDataExtractorEsqlSizing#CHUNK_HEADROOM_FACTOR}). The last entry is {@code lastLength}.
     */
    private static long[] shrinkLengths(int shrinks, long lastLength) {
        long[] lengths = new long[shrinks + 1];
        long length = lastLength;
        for (int i = shrinks; i >= 0; i--) {
            lengths[i] = length;
            length = Math.multiplyExact(length, ChunkedDataExtractorEsqlSizing.CHUNK_HEADROOM_FACTOR);
        }
        return lengths;
    }

    private static class StubSubExtractor implements DataExtractor {

        private final DataSummary summary;
        private final SearchInterval searchInterval;
        private final List<InputStream> streams = new ArrayList<>();
        private final long rowCount;
        private boolean hasNext = true;

        StubSubExtractor(SearchInterval searchInterval, InputStream... streams) {
            this(searchInterval, null, Result.ROW_COUNT_UNKNOWN, streams);
        }

        StubSubExtractor(SearchInterval searchInterval, DataSummary summary, InputStream... streams) {
            this(searchInterval, summary, Result.ROW_COUNT_UNKNOWN, streams);
        }

        StubSubExtractor(SearchInterval searchInterval, long rowCount, InputStream... streams) {
            this(searchInterval, null, rowCount, streams);
        }

        StubSubExtractor(SearchInterval searchInterval, DataSummary summary, long rowCount, InputStream... streams) {
            this.searchInterval = searchInterval;
            this.summary = summary;
            this.rowCount = rowCount;
            Collections.addAll(this.streams, streams);
        }

        SearchInterval searchInterval() {
            return searchInterval;
        }

        @Override
        public DataSummary getSummary() {
            return summary;
        }

        @Override
        public boolean hasNext() {
            return hasNext;
        }

        @Override
        public Result next() {
            if (streams.isEmpty()) {
                hasNext = false;
                return new Result(searchInterval, Optional.empty(), List.of());
            }
            return new Result(searchInterval, Optional.of(streams.remove(0)), List.of(), rowCount);
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void cancel() {
            // do nothing
        }

        @Override
        public void destroy() {
            // do nothing
        }

        @Override
        public long getEndTime() {
            return 0;
        }
    }

    private static class StubSubExtractorWithClusterStates extends StubSubExtractor {
        private final List<LinkedClusterState> linkedClusterStates;

        StubSubExtractorWithClusterStates(
            SearchInterval searchInterval,
            List<LinkedClusterState> linkedClusterStates,
            InputStream... streams
        ) {
            super(searchInterval, streams);
            this.linkedClusterStates = linkedClusterStates;
        }

        @Override
        public Result next() {
            Result base = super.next();
            return new Result(base.searchInterval(), base.data(), linkedClusterStates);
        }
    }

    /**
     * A summary extractor that throws {@link ResourceNotFoundException} from {@link #getSummary()} to simulate
     * a CCS search where a remote cluster is skipped. The skipped cluster states are available via
     * {@link #getLinkedClusterStates()} so that callers can capture them before the exception propagates.
     */
    private static class StubSummaryExtractorThrowingWithClusterStates implements DataExtractor {
        private final List<LinkedClusterState> linkedClusterStates;

        StubSummaryExtractorThrowingWithClusterStates(List<LinkedClusterState> linkedClusterStates) {
            this.linkedClusterStates = linkedClusterStates;
        }

        @Override
        public DataSummary getSummary() {
            throw new ResourceNotFoundException("remote cluster skipped");
        }

        @Override
        public List<LinkedClusterState> getLinkedClusterStates() {
            return linkedClusterStates;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public Result next() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void cancel() {}

        @Override
        public void destroy() {}

        @Override
        public long getEndTime() {
            return 0;
        }
    }

    private static class StubSummaryExtractorWithClusterStates extends StubSubExtractor {
        private final List<LinkedClusterState> linkedClusterStates;

        StubSummaryExtractorWithClusterStates(DataSummary summary, List<LinkedClusterState> linkedClusterStates) {
            super(new SearchInterval(0L, 0L), summary);
            this.linkedClusterStates = linkedClusterStates;
        }

        @Override
        public List<LinkedClusterState> getLinkedClusterStates() {
            return linkedClusterStates;
        }
    }

    /** A chunk extractor whose query fails because a remote cluster was skipped. */
    private static class StubChunkExtractorThrowingWithClusterStates extends StubSummaryExtractorThrowingWithClusterStates {
        StubChunkExtractorThrowingWithClusterStates(List<LinkedClusterState> linkedClusterStates) {
            super(linkedClusterStates);
        }

        @Override
        public boolean hasNext() {
            return true;
        }

        @Override
        public Result next() {
            throw new ResourceNotFoundException("remote cluster skipped");
        }
    }
}
