/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.scroll;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionRequestBuilder;
import org.elasticsearch.action.search.ClearScrollRequest;
import org.elasticsearch.action.search.ClearScrollResponse;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportClearScrollAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.aggregations.metrics.Min;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedTimingStats;
import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry.ExtractorType;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetryTestSupport;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter.DatafeedTimingStatsPersister;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DataSummary;
import org.elasticsearch.xpack.ml.extractor.DocValueField;
import org.elasticsearch.xpack.ml.extractor.ExtractedField;
import org.elasticsearch.xpack.ml.extractor.TimeField;
import org.elasticsearch.xpack.ml.test.SearchHitTestUtil;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.stream.Collectors;

import static java.util.Collections.emptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ScrollDataExtractorTests extends ESTestCase {

    private Client client;
    private ScrollDataExtractorFactory scrollDataExtractorFactory;
    private List<ActionRequestBuilder<?, SearchResponse>> capturedSearchRequests;
    private List<String> capturedContinueScrollIds;
    private ArgumentCaptor<ClearScrollRequest> capturedClearScrollRequests;
    private String jobId;
    private TimeBasedExtractedFields extractedFields;
    private List<String> indices;
    private QueryBuilder query;
    private List<SearchSourceBuilder.ScriptField> scriptFields;
    private int scrollSize;
    private long initScrollStartTime;
    private DatafeedTimingStatsReporter timingStatsReporter;

    private class TestDataExtractor extends ScrollDataExtractor {

        private final Queue<Tuple<SearchResponse, ElasticsearchException>> responses = new LinkedList<>();
        private int numScrollReset;

        TestDataExtractor(long start, long end) {
            this(createContext(start, end));
        }

        TestDataExtractor(long start, long end, ScrollDataExtractorFactory factory) {
            super(client, createContext(start, end), timingStatsReporter, DatafeedSearchTelemetry.NOOP, factory);
        }

        TestDataExtractor(ScrollDataExtractorContext context) {
            super(client, context, timingStatsReporter, DatafeedSearchTelemetry.NOOP, scrollDataExtractorFactory);
        }

        TestDataExtractor(ScrollDataExtractorContext context, DatafeedSearchTelemetry searchTelemetry) {
            super(client, context, timingStatsReporter, searchTelemetry, scrollDataExtractorFactory);
        }

        @Override
        protected InputStream initScroll(long startTimestamp) throws IOException {
            initScrollStartTime = startTimestamp;
            return super.initScroll(startTimestamp);
        }

        @Override
        protected SearchResponse executeSearchRequest(ActionRequestBuilder<?, SearchResponse> searchRequestBuilder) {
            capturedSearchRequests.add(searchRequestBuilder);
            Tuple<SearchResponse, ElasticsearchException> responseOrException = responses.remove();
            if (responseOrException.v2() != null) {
                throw responseOrException.v2();
            }
            return responseOrException.v1();
        }

        @Override
        protected SearchResponse executeSearchScrollRequest(String scrollId) {
            capturedContinueScrollIds.add(scrollId);
            Tuple<SearchResponse, ElasticsearchException> responseOrException = responses.remove();
            if (responseOrException.v2() != null) {
                throw responseOrException.v2();
            }
            return responseOrException.v1();
        }

        @Override
        void markScrollAsErrored() {
            ++numScrollReset;
            super.markScrollAsErrored();
        }

        int getNumScrollReset() {
            return numScrollReset;
        }

        void setNextResponse(SearchResponse searchResponse) {
            responses.add(Tuple.tuple(searchResponse, null));
        }

        void setNextResponseToError(ElasticsearchException ex) {
            responses.add(Tuple.tuple(null, ex));
        }

        public long getInitScrollStartTime() {
            return initScrollStartTime;
        }

        public Long getLastTimestamp() {
            return lastTimestamp;
        }
    }

    @Before
    @SuppressWarnings("unchecked")
    public void setUpTests() {
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        capturedSearchRequests = new ArrayList<>();
        capturedContinueScrollIds = new ArrayList<>();
        jobId = "test-job";
        ExtractedField timeField = new TimeField("time", ExtractedField.Method.DOC_VALUE);
        extractedFields = new TimeBasedExtractedFields(
            timeField,
            Arrays.asList(timeField, new DocValueField("field_1", Collections.singleton("keyword")))
        );
        indices = Arrays.asList("index-1", "index-2");
        query = QueryBuilders.matchAllQuery();
        scriptFields = Collections.emptyList();
        scrollSize = 1000;

        capturedClearScrollRequests = ArgumentCaptor.forClass(ClearScrollRequest.class);
        ActionFuture<ClearScrollResponse> successfulClearScrollFuture = mock(ActionFuture.class);
        when(successfulClearScrollFuture.actionGet()).thenReturn(new ClearScrollResponse(true, 1));
        when(client.execute(same(TransportClearScrollAction.TYPE), capturedClearScrollRequests.capture())).thenReturn(
            successfulClearScrollFuture
        );
        timingStatsReporter = new DatafeedTimingStatsReporter(new DatafeedTimingStats(jobId), mock(DatafeedTimingStatsPersister.class));
        scrollDataExtractorFactory = mock(ScrollDataExtractorFactory.class);
        when(scrollDataExtractorFactory.hasOrphanedScrollIds()).thenReturn(false);
    }

    public void testSinglePageExtraction() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);

        assertThat(extractor.hasNext(), is(true));
        DataExtractor.Result result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 2000L)));
        Optional<InputStream> stream = result.data();
        assertThat(stream.isPresent(), is(true));
        String expectedStream = "{\"time\":1100,\"field_1\":\"a1\"} {\"time\":1200,\"field_1\":\"a2\"}";
        assertThat(asString(stream.get()), equalTo(expectedStream));

        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));
        assertThat(capturedSearchRequests.size(), equalTo(1));

        String searchRequest = capturedSearchRequests.get(0).toString().replaceAll("\\s", "");
        assertThat(searchRequest, containsString("\"size\":1000"));
        assertThat(
            searchRequest,
            containsString(
                "\"query\":{\"bool\":{\"filter\":[{\"match_all\":{\"boost\":1.0}},"
                    + "{\"range\":{\"time\":{\"gte\":1000,\"lt\":2000,"
                    + "\"format\":\"epoch_millis\",\"boost\":1.0}}}]"
            )
        );
        assertThat(searchRequest, containsString("\"sort\":[{\"time\":{\"order\":\"asc\"}}]"));
        assertThat(searchRequest, containsString("\"stored_fields\":\"_none_\""));

        assertThat(capturedContinueScrollIds.size(), equalTo(1));
        assertThat(capturedContinueScrollIds.get(0), equalTo(response1.getScrollId()));

        List<String> capturedClearScrollIds = getCapturedClearScrollIds();
        assertThat(capturedClearScrollIds.size(), equalTo(1));
        assertThat(capturedClearScrollIds.get(0), equalTo(response2.getScrollId()));
    }

    public void testPageShouldCountEveryHitAsInScopeAndSent() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 10000L);
        extractor.setNextResponse(
            createSearchResponse(Arrays.asList(1100L, 1100L, 1200L), Arrays.asList("a1", "a2", "a3"), Arrays.asList("b1", "b2", "b3"))
        );

        DataExtractor.Result result = extractor.next();

        assertThat(
            result.docCounts(),
            equalTo(Map.of(1100L, new DataExtractor.DocCounts(2, 2, false), 1200L, new DataExtractor.DocCounts(1, 1, false)))
        );
        extractor.setNextResponse(createEmptySearchResponse());
        assertThat(extractor.next().docCounts().isEmpty(), is(true));
    }

    public void testMultiplePageExtraction() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 10000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1000L, 2000L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);

        assertThat(extractor.hasNext(), is(true));
        DataExtractor.Result result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 10000L)));
        Optional<InputStream> stream = result.data();
        assertThat(stream.isPresent(), is(true));
        String expectedStream = """
            {"time":1000,"field_1":"a1"} {"time":2000,"field_1":"a2"}""";
        assertThat(asString(stream.get()), equalTo(expectedStream));

        SearchResponse response2 = createSearchResponse(Arrays.asList(3000L, 4000L), Arrays.asList("a3", "a4"), Arrays.asList("b3", "b4"));
        extractor.setNextResponse(response2);

        assertThat(extractor.hasNext(), is(true));
        result = extractor.next();
        assertThat(result.searchInterval(), equalTo(new SearchInterval(1000L, 10000L)));
        stream = result.data();
        assertThat(stream.isPresent(), is(true));
        expectedStream = """
            {"time":3000,"field_1":"a3"} {"time":4000,"field_1":"a4"}""";
        assertThat(asString(stream.get()), equalTo(expectedStream));

        SearchResponse response3 = createEmptySearchResponse();
        extractor.setNextResponse(response3);
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));
        assertThat(capturedSearchRequests.size(), equalTo(1));

        String searchRequest1 = capturedSearchRequests.get(0).toString().replaceAll("\\s", "");
        assertThat(searchRequest1, containsString("\"size\":1000"));
        assertThat(
            searchRequest1,
            containsString(
                "\"query\":{\"bool\":{\"filter\":[{\"match_all\":{\"boost\":1.0}},"
                    + "{\"range\":{\"time\":{\"gte\":1000,\"lt\":10000,"
                    + "\"format\":\"epoch_millis\",\"boost\":1.0}}}]"
            )
        );
        assertThat(searchRequest1, containsString("\"sort\":[{\"time\":{\"order\":\"asc\"}}]"));

        assertThat(capturedContinueScrollIds.size(), equalTo(2));
        assertThat(capturedContinueScrollIds.get(0), equalTo(response1.getScrollId()));
        assertThat(capturedContinueScrollIds.get(1), equalTo(response2.getScrollId()));

        List<String> capturedClearScrollIds = getCapturedClearScrollIds();
        assertThat(capturedClearScrollIds.size(), equalTo(1));
        assertThat(capturedClearScrollIds.get(0), equalTo(response3.getScrollId()));
    }

    public void testMultiplePageExtractionGivenCancel() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 10000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1000L, 2000L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);

        assertThat(extractor.hasNext(), is(true));
        Optional<InputStream> stream = extractor.next().data();
        assertThat(stream.isPresent(), is(true));
        String expectedStream = """
            {"time":1000,"field_1":"a1"} {"time":2000,"field_1":"a2"}""";
        assertThat(asString(stream.get()), equalTo(expectedStream));

        extractor.cancel();

        SearchResponse response2 = createSearchResponse(
            Arrays.asList(2000L, 2000L, 3000L),
            Arrays.asList("a3", "a4", "a5"),
            Arrays.asList("b3", "b4", "b5")
        );
        extractor.setNextResponse(response2);

        assertThat(extractor.isCancelled(), is(true));
        assertThat(extractor.hasNext(), is(true));
        stream = extractor.next().data();
        assertThat(stream.isPresent(), is(true));
        expectedStream = """
            {"time":2000,"field_1":"a3"} {"time":2000,"field_1":"a4"}""";
        assertThat(asString(stream.get()), equalTo(expectedStream));
        assertThat(extractor.hasNext(), is(false));

        List<String> capturedClearScrollIds = getCapturedClearScrollIds();
        assertThat(capturedClearScrollIds.size(), equalTo(1));
        assertThat(capturedClearScrollIds.get(0), equalTo(response2.getScrollId()));
    }

    public void testExtractionGivenInitSearchResponseHasError() {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));

        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);
    }

    public void testExtractionGivenContinueScrollResponseHasError() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 10000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1000L, 2000L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);

        assertThat(extractor.hasNext(), is(true));
        Optional<InputStream> stream = extractor.next().data();
        assertThat(stream.isPresent(), is(true));

        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);

        assertThat(extractor.getNumScrollReset(), equalTo(1));
    }

    public void testExtractionGivenInitSearchResponseEncounteredFailure() {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));

        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);
    }

    public void testResetScrollAfterShardFailure() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse goodResponse = createSearchResponse(
            Arrays.asList(1100L, 1200L),
            Arrays.asList("a1", "a2"),
            Arrays.asList("b1", "b2")
        );
        extractor.setNextResponse(goodResponse);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        // goodResponse needs to be recreated because previous response is consumed (deleted/modified) while processing the response.
        goodResponse = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(goodResponse);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));

        // first response is good
        assertThat(extractor.hasNext(), is(true));
        Optional<InputStream> output = extractor.next().data();
        assertThat(output.isPresent(), is(true));
        // this should recover from the first shard failure and try again
        assertThat(extractor.hasNext(), is(true));
        output = extractor.next().data();
        assertThat(output.isPresent(), is(true));
        // A second failure is not tolerated
        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);

        assertThat(extractor.getNumScrollReset(), equalTo(1));
    }

    public void testResetScrollUsesLastResultTimestamp() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse goodResponse = createSearchResponse(
            Arrays.asList(1100L, 1200L),
            Arrays.asList("a1", "a2"),
            Arrays.asList("b1", "b2")
        );

        extractor.setNextResponse(goodResponse);
        extractor.setNextResponseToError(new ElasticsearchException("something not search phase exception"));
        extractor.setNextResponseToError(new ElasticsearchException("something not search phase exception"));

        Optional<InputStream> output = extractor.next().data();
        assertThat(output.isPresent(), is(true));
        assertEquals(1000L, extractor.getInitScrollStartTime());

        expectThrows(ElasticsearchException.class, extractor::next);
        // the new start time after error is the last record timestamp +1
        assertEquals(1201L, extractor.getInitScrollStartTime());
    }

    public void testResetScrollAfterSearchPhaseExecutionException() throws IOException {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);
        SearchResponse firstResponse = createSearchResponse(
            Arrays.asList(1100L, 1200L),
            Arrays.asList("a1", "a2"),
            Arrays.asList("b1", "b2")
        );

        SearchResponse secondResponse = createSearchResponse(
            Arrays.asList(1300L, 1400L),
            Arrays.asList("a1", "a2"),
            Arrays.asList("b1", "b2")
        );

        extractor.setNextResponse(firstResponse);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        extractor.setNextResponse(secondResponse);
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));

        // first response is good
        assertThat(extractor.hasNext(), is(true));
        Optional<InputStream> output = extractor.next().data();
        assertThat(output.isPresent(), is(true));
        // this should recover from the SearchPhaseExecutionException and try again
        assertThat(extractor.hasNext(), is(true));
        output = extractor.next().data();
        assertThat(output.isPresent(), is(true));
        assertEquals(Long.valueOf(1400L), extractor.getLastTimestamp());
        // A second failure is not tolerated
        assertThat(extractor.hasNext(), is(true));
        expectThrows(SearchPhaseExecutionException.class, extractor::next);

        assertThat(extractor.getNumScrollReset(), equalTo(1));
    }

    public void testSearchPhaseExecutionExceptionOnInitScroll() {
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));
        extractor.setNextResponseToError(new SearchPhaseExecutionException("search phase 1", "boom", List.of()));

        expectThrows(SearchPhaseExecutionException.class, extractor::next);

        assertThat(extractor.getNumScrollReset(), equalTo(1));
    }

    public void testDomainSplitScriptField() throws IOException {

        SearchSourceBuilder.ScriptField withoutSplit = new SearchSourceBuilder.ScriptField("script1", mockScript("return 1+1;"), false);
        SearchSourceBuilder.ScriptField withSplit = new SearchSourceBuilder.ScriptField(
            "script2",
            new Script(ScriptType.INLINE, "painless", "return domainSplit('foo.com', params);", emptyMap()),
            false
        );

        List<SearchSourceBuilder.ScriptField> sFields = Arrays.asList(withoutSplit, withSplit);
        ScrollDataExtractorContext context = new ScrollDataExtractorContext(
            jobId,
            extractedFields,
            indices,
            query,
            sFields,
            scrollSize,
            1000,
            2000,
            Collections.emptyMap(),
            SearchRequest.DEFAULT_INDICES_OPTIONS,
            Collections.emptyMap(),
            null
        );

        TestDataExtractor extractor = new TestDataExtractor(context);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);

        assertThat(extractor.hasNext(), is(true));
        Optional<InputStream> stream = extractor.next().data();
        assertThat(stream.isPresent(), is(true));
        String expectedStream = """
            {"time":1100,"field_1":"a1"} {"time":1200,"field_1":"a2"}""";
        assertThat(asString(stream.get()), equalTo(expectedStream));

        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);
        assertThat(extractor.hasNext(), is(true));
        assertThat(extractor.next().data().isPresent(), is(false));
        assertThat(extractor.hasNext(), is(false));
        assertThat(capturedSearchRequests.size(), equalTo(1));

        String searchRequest = XContentHelper.stripWhitespace(capturedSearchRequests.get(0).toString());
        assertThat(searchRequest, containsString("\"size\":1000"));
        assertThat(
            searchRequest,
            containsString(
                "\"query\":{\"bool\":{\"filter\":[{\"match_all\":{\"boost\":1.0}},"
                    + "{\"range\":{\"time\":{\"gte\":1000,\"lt\":2000,"
                    + "\"format\":\"epoch_millis\",\"boost\":1.0}}}]"
            )
        );
        assertThat(searchRequest, containsString("\"sort\":[{\"time\":{\"order\":\"asc\"}}]"));
        assertThat(searchRequest, containsString("\"stored_fields\":\"_none_\""));

        // Check for the scripts
        assertThat(searchRequest, containsString("""
            {"script":{"source":"return 1+1;","lang":"mockscript"}"""));

        assertThat(capturedContinueScrollIds.size(), equalTo(1));
        assertThat(capturedContinueScrollIds.get(0), equalTo(response1.getScrollId()));

        List<String> capturedClearScrollIds = getCapturedClearScrollIds();
        assertThat(capturedClearScrollIds.size(), equalTo(1));
        assertThat(capturedClearScrollIds.get(0), equalTo(response2.getScrollId()));
    }

    public void testGetSummary() {
        ScrollDataExtractorContext context = createContext(1000L, 2300L);
        TestDataExtractor extractor = new TestDataExtractor(context);
        extractor.setNextResponse(createSummaryResponse(1001L, 2299L, 10L));

        DataSummary summary = extractor.getSummary();
        assertThat(summary.earliestTime(), equalTo(1001L));
        assertThat(summary.latestTime(), equalTo(2299L));
        assertThat(summary.totalHits(), equalTo(10L));

        assertThat(capturedSearchRequests.size(), equalTo(1));
        String searchRequest = capturedSearchRequests.get(0).toString().replaceAll("\\s", "");
        assertThat(searchRequest, containsString("\"size\":0"));
        assertThat(
            searchRequest,
            containsString(
                "\"query\":{\"bool\":{\"filter\":[{\"match_all\":{\"boost\":1.0}},"
                    + "{\"range\":{\"time\":{\"gte\":1000,\"lt\":2300,"
                    + "\"format\":\"epoch_millis\",\"boost\":1.0}}}]"
            )
        );
        assertThat(
            searchRequest,
            containsString(
                "\"aggregations\":{\"earliest_time\":{\"min\":{\"field\":\"time\"}}," + "\"latest_time\":{\"max\":{\"field\":\"time\"}}}}"
            )
        );
        assertThat(searchRequest, not(containsString("\"track_total_hits\":false")));
        assertThat(searchRequest, not(containsString("\"sort\"")));
    }

    public void testGetSummarySetsProjectRouting() {
        String projectRouting = "_alias:prod-*";
        ScrollDataExtractorContext context = createContext(1000L, 2300L, projectRouting);
        TestDataExtractor extractor = new TestDataExtractor(context);
        extractor.setNextResponse(createSummaryResponse(1001L, 2299L, 10L));

        DataSummary summary = extractor.getSummary();
        assertThat(summary.earliestTime(), equalTo(1001L));
        assertThat(summary.latestTime(), equalTo(2299L));
        assertThat(summary.totalHits(), equalTo(10L));

        assertThat(capturedSearchRequests.size(), equalTo(1));
        SearchRequest request = (SearchRequest) capturedSearchRequests.get(0).request();
        assertThat(request.getProjectRouting(), equalTo(projectRouting));
    }

    public void testExtractionSetsProjectRouting() throws IOException {
        String projectRouting = "_project._region:us-*";
        ScrollDataExtractorContext context = createContext(1000L, 2000L, projectRouting);
        TestDataExtractor extractor = new TestDataExtractor(context);
        extractor.setNextResponse(createSearchResponse(Arrays.asList(1100L), Arrays.asList("a1"), Arrays.asList("b1")));

        assertThat(extractor.hasNext(), is(true));
        extractor.next();

        assertThat(capturedSearchRequests.size(), greaterThanOrEqualTo(1));
        SearchRequest request = (SearchRequest) capturedSearchRequests.get(0).request();
        assertThat(request.getProjectRouting(), equalTo(projectRouting));
    }

    @SuppressWarnings("unchecked")
    public void testDestroyTransfersFailedScrollIdsToFactory() throws IOException {
        // Make all ClearScroll attempts fail to simulate an ongoing network disruption
        ActionFuture<Object> failingFuture = mock(ActionFuture.class);
        when(failingFuture.actionGet()).thenThrow(new ElasticsearchException("network disruption"));
        when(client.execute(same(TransportClearScrollAction.TYPE), any(ClearScrollRequest.class))).thenReturn((ActionFuture) failingFuture);

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        // Get a scroll ID by fetching the first page
        SearchResponse response1 = createCcsSearchResponse(
            Arrays.asList(1100L, 1200L),
            Arrays.asList("a1", "a2"),
            Arrays.asList("b1", "b2")
        );
        extractor.setNextResponse(response1);
        extractor.next();

        // Trigger an error on continue-scroll; clearScroll() will fail → ID lands in failedClearScrollIds
        extractor.setNextResponseToError(new ElasticsearchException("boom"));
        // Second error for the retry in tryNextStream (searchHasShardFailure path)
        extractor.setNextResponseToError(new ElasticsearchException("boom"));
        expectThrows(ElasticsearchException.class, extractor::next);

        // destroy() retries the IDs from failedClearScrollIds; they still fail → transferred to factory
        extractor.destroy();

        verify(scrollDataExtractorFactory).addOrphanedScrollIds(anyList());
    }

    public void testDestroyRetriesFactoryOrphanedScrollIds() throws IOException {
        // Return false during initScroll() so that call is skipped, then true during destroy().
        when(scrollDataExtractorFactory.hasOrphanedScrollIds()).thenReturn(false, true);

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);
        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);

        extractor.next();
        extractor.next(); // exhaust the scroll

        extractor.destroy();

        verify(scrollDataExtractorFactory).retryClearOrphanedScrollIds();
    }

    public void testDestroySkipsRetryWhenNoFactoryOrphans() throws IOException {
        when(scrollDataExtractorFactory.hasOrphanedScrollIds()).thenReturn(false);

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);
        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);

        extractor.next();
        extractor.next(); // exhaust the scroll

        extractor.destroy();

        verify(scrollDataExtractorFactory, never()).retryClearOrphanedScrollIds();
    }

    public void testInitScrollTriggersRetryWhenOrphansExist() throws IOException {
        when(scrollDataExtractorFactory.hasOrphanedScrollIds()).thenReturn(true);

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);
        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);

        extractor.next(); // triggers initScroll()

        verify(scrollDataExtractorFactory).retryClearOrphanedScrollIds();
    }

    public void testInitScrollSkipsRetryWhenNoOrphans() throws IOException {
        when(scrollDataExtractorFactory.hasOrphanedScrollIds()).thenReturn(false);

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L, 1200L), Arrays.asList("a1", "a2"), Arrays.asList("b1", "b2"));
        extractor.setNextResponse(response1);
        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);

        extractor.next(); // triggers initScroll()

        verify(scrollDataExtractorFactory, never()).retryClearOrphanedScrollIds();
    }

    @SuppressWarnings("unchecked")
    public void testLocalScrollClearWithSucceededFalseShouldNotQueueOrphan() throws IOException {
        ActionFuture<ClearScrollResponse> failedClearFuture = mock(ActionFuture.class);
        when(failedClearFuture.actionGet()).thenReturn(new ClearScrollResponse(false, 0));
        when(client.execute(same(TransportClearScrollAction.TYPE), any(ClearScrollRequest.class))).thenReturn(
            (ActionFuture) failedClearFuture
        );

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L), Arrays.asList("a1"), Arrays.asList("b1"));
        when(response1.getClusters()).thenReturn(null);
        extractor.setNextResponse(response1);
        extractor.next();

        SearchResponse response2 = createEmptySearchResponse();
        when(response2.getClusters()).thenReturn(null);
        extractor.setNextResponse(response2);
        extractor.next();

        extractor.destroy();

        verify(scrollDataExtractorFactory, never()).addOrphanedScrollIds(anyList());
    }

    @SuppressWarnings("unchecked")
    public void testLocalScrollClearTransportExceptionShouldNotQueueOrphan() throws IOException {
        ActionFuture<ClearScrollResponse> throwingClearFuture = mock(ActionFuture.class);
        when(throwingClearFuture.actionGet()).thenThrow(new ElasticsearchException("network disruption"));
        when(client.execute(same(TransportClearScrollAction.TYPE), any(ClearScrollRequest.class))).thenReturn(
            (ActionFuture) throwingClearFuture
        );

        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L);

        SearchResponse response1 = createSearchResponse(Arrays.asList(1100L), Arrays.asList("a1"), Arrays.asList("b1"));
        when(response1.getClusters()).thenReturn(null);
        extractor.setNextResponse(response1);
        extractor.next();

        SearchResponse response2 = createEmptySearchResponse();
        when(response2.getClusters()).thenReturn(null);
        extractor.setNextResponse(response2);
        extractor.next();

        extractor.destroy();

        verify(scrollDataExtractorFactory, never()).addOrphanedScrollIds(anyList());
    }

    @SuppressWarnings("unchecked")
    public void testCcsScrollClearWithSucceededFalseShouldQueueOrphanWithMetadata() throws IOException {
        ActionFuture<ClearScrollResponse> failedClearFuture = mock(ActionFuture.class);
        when(failedClearFuture.actionGet()).thenReturn(new ClearScrollResponse(false, 0));
        when(client.execute(same(TransportClearScrollAction.TYPE), any(ClearScrollRequest.class))).thenReturn(
            (ActionFuture) failedClearFuture
        );

        ScrollDataExtractorFactory realFactory = createRealScrollDataExtractorFactory();
        TestDataExtractor extractor = new TestDataExtractor(1000L, 2000L, realFactory);

        SearchResponse ccsResponse = createCcsSearchResponse(Arrays.asList(1100L), Arrays.asList("a1"), Arrays.asList("b1"));
        extractor.setNextResponse(ccsResponse);
        extractor.next();

        SearchResponse response2 = createEmptySearchResponse();
        extractor.setNextResponse(response2);
        extractor.next();
        extractor.destroy();

        assertThat(realFactory.orphanedScrolls.isEmpty(), is(false));
        ScrollDataExtractorFactory.OrphanedScroll orphan = realFactory.orphanedScrolls.peek();
        assertThat(orphan.scrollId(), equalTo(response2.getScrollId()));
        // Contract: destroy() calls retryClearOrphanedScrollIds(); if clear still fails, retry count must advance.
        assertThat(orphan.retryAttempts(), greaterThan(0));
    }

    public void testEmptySearchShouldRecordZeroInTelemetry() throws IOException {
        DatafeedSearchTelemetryTestSupport telemetrySupport = new DatafeedSearchTelemetryTestSupport();
        TestDataExtractor extractor = new TestDataExtractor(createContext(1000L, 2000L, null, 1000), telemetrySupport.telemetry);
        extractor.setNextResponse(createEmptySearchResponse());
        extractor.next();
        verify(telemetrySupport.resultCountHistogram).record(
            0,
            Map.of(DatafeedSearchTelemetry.EXTRACTOR_TYPE_ATTRIBUTE, ExtractorType.SCROLL.attributeValue())
        );
        verify(telemetrySupport.pageSizeHistogram).record(
            1000,
            Map.of(DatafeedSearchTelemetry.EXTRACTOR_TYPE_ATTRIBUTE, ExtractorType.SCROLL.attributeValue())
        );
    }

    public void testFullPageThenEmptyShouldNotRecordFullPageInTelemetry() throws IOException {
        DatafeedSearchTelemetryTestSupport telemetrySupport = new DatafeedSearchTelemetryTestSupport();
        TestDataExtractor extractor = new TestDataExtractor(createContext(1000L, 10000L, null, 2), telemetrySupport.telemetry);
        extractor.setNextResponse(createSearchResponseWithHitCount(2));
        extractor.next();
        extractor.setNextResponse(createEmptySearchResponse());
        extractor.next();
        verify(telemetrySupport.fullPageCounter, never()).incrementBy(anyLong(), anyMap());
    }

    public void testFullPageThenNonEmptyShouldRecordFullPageOnceInTelemetry() throws IOException {
        DatafeedSearchTelemetryTestSupport telemetrySupport = new DatafeedSearchTelemetryTestSupport();
        TestDataExtractor extractor = new TestDataExtractor(createContext(1000L, 10000L, null, 2), telemetrySupport.telemetry);
        extractor.setNextResponse(createSearchResponseWithHitCount(2));
        extractor.next();
        extractor.setNextResponse(createSearchResponseWithHitCount(1));
        extractor.next();
        extractor.setNextResponse(createEmptySearchResponse());
        extractor.next();
        verify(telemetrySupport.fullPageCounter, times(1)).incrementBy(
            1,
            Map.of(DatafeedSearchTelemetry.EXTRACTOR_TYPE_ATTRIBUTE, ExtractorType.SCROLL.attributeValue())
        );
    }

    public void testScrollSizeShouldRecordRawPageSizeInTelemetry() throws IOException {
        DatafeedSearchTelemetryTestSupport telemetrySupport = new DatafeedSearchTelemetryTestSupport();
        TestDataExtractor extractor = new TestDataExtractor(createContext(1000L, 2000L, null, 500), telemetrySupport.telemetry);
        extractor.setNextResponse(createSearchResponseWithHitCount(1));
        extractor.next();
        verify(telemetrySupport.resultCountHistogram).record(
            1,
            Map.of(DatafeedSearchTelemetry.EXTRACTOR_TYPE_ATTRIBUTE, ExtractorType.SCROLL.attributeValue())
        );
        verify(telemetrySupport.pageSizeHistogram).record(
            500,
            Map.of(DatafeedSearchTelemetry.EXTRACTOR_TYPE_ATTRIBUTE, ExtractorType.SCROLL.attributeValue())
        );
    }

    private ScrollDataExtractorFactory createRealScrollDataExtractorFactory() {
        DatafeedConfig datafeedConfig = mock(DatafeedConfig.class);
        when(datafeedConfig.getHeaders()).thenReturn(Collections.emptyMap());
        Job job = mock(Job.class);
        when(job.getId()).thenReturn(jobId);
        return new ScrollDataExtractorFactory(
            client,
            datafeedConfig,
            null,
            job,
            extractedFields,
            NamedXContentRegistry.EMPTY,
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP
        );
    }

    private ScrollDataExtractorContext createContext(long start, long end) {
        return createContext(start, end, null);
    }

    private ScrollDataExtractorContext createContext(long start, long end, String projectRouting) {
        return createContext(start, end, projectRouting, scrollSize);
    }

    private ScrollDataExtractorContext createContext(long start, long end, String projectRouting, int contextScrollSize) {
        return new ScrollDataExtractorContext(
            jobId,
            extractedFields,
            indices,
            query,
            scriptFields,
            contextScrollSize,
            start,
            end,
            Collections.emptyMap(),
            SearchRequest.DEFAULT_INDICES_OPTIONS,
            Collections.emptyMap(),
            projectRouting
        );
    }

    private SearchResponse createEmptySearchResponse() {
        return createSearchResponse(Collections.emptyList(), Collections.emptyList(), Collections.emptyList());
    }

    private SearchResponse createSearchResponseWithHitCount(int hitCount) {
        List<Long> timestamps = new ArrayList<>(hitCount);
        List<String> field1Values = new ArrayList<>(hitCount);
        List<String> field2Values = new ArrayList<>(hitCount);
        for (int i = 0; i < hitCount; i++) {
            timestamps.add(1000L + i);
            field1Values.add("a" + i);
            field2Values.add("b" + i);
        }
        return createSearchResponse(timestamps, field1Values, field2Values);
    }

    private SearchResponse createSearchResponse(List<Long> timestamps, List<String> field1Values, List<String> field2Values) {
        SearchResponse searchResponse = mock(SearchResponse.class);
        when(searchResponse.status()).thenReturn(RestStatus.OK);
        when(searchResponse.getScrollId()).thenReturn(randomAlphaOfLength(1000));
        List<SearchHit> hits = new ArrayList<>();
        for (int i = 0; i < timestamps.size(); i++) {
            Map<String, DocumentField> fields = new HashMap<>();
            fields.put(extractedFields.timeField(), new DocumentField("time", Collections.singletonList(timestamps.get(i))));
            fields.put("field_1", new DocumentField("field_1", Collections.singletonList(field1Values.get(i))));
            fields.put("field_2", new DocumentField("field_2", Collections.singletonList(field2Values.get(i))));
            SearchHit hit = new SearchHit(randomInt(), null);
            hit.addDocumentFields(fields, Map.of());
            hits.add(hit);
        }
        SearchHits searchHits = new SearchHits(hits.toArray(SearchHits.EMPTY), new TotalHits(hits.size(), TotalHits.Relation.EQUAL_TO), 1);
        when(searchResponse.getHits()).thenReturn(searchHits);
        when(searchResponse.getTook()).thenReturn(TimeValue.timeValueMillis(randomNonNegativeLong()));
        SearchHitTestUtil.stubSearchResponseDecRefsHits(searchResponse, searchHits);
        return searchResponse;
    }

    private SearchResponse createCcsSearchResponse(List<Long> timestamps, List<String> field1Values, List<String> field2Values) {
        SearchResponse searchResponse = createSearchResponse(timestamps, field1Values, field2Values);
        Map<String, SearchResponse.Cluster> clusterInfo = new HashMap<>();
        clusterInfo.put("remote", new SearchResponse.Cluster("remote", "*", false, null));
        SearchResponse.Clusters realClusters = new SearchResponse.Clusters(clusterInfo);
        when(searchResponse.getClusters()).thenReturn(realClusters);
        return searchResponse;
    }

    private SearchResponse createSummaryResponse(long start, long end, long totalHits) {
        SearchResponse searchResponse = mock(SearchResponse.class);
        SearchHits summaryHits = new SearchHits(SearchHits.EMPTY, new TotalHits(totalHits, TotalHits.Relation.EQUAL_TO), 1);
        when(searchResponse.getHits()).thenReturn(summaryHits);
        when(searchResponse.getAggregations()).thenReturn(
            InternalAggregations.from(List.of(new Min("earliest_time", start, null, null), new Max("latest_time", end, null, null)))
        );
        SearchHitTestUtil.stubSearchResponseDecRefsHits(searchResponse, summaryHits);
        return searchResponse;
    }

    private List<String> getCapturedClearScrollIds() {
        return capturedClearScrollRequests.getAllValues().stream().map(r -> r.getScrollIds().get(0)).collect(Collectors.toList());
    }

    private static String asString(InputStream inputStream) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
            return reader.lines().collect(Collectors.joining("\n"));
        }
    }
}
