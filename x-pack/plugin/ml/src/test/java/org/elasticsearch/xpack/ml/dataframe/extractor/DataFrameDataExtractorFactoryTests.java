/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.dataframe.extractor;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsAction;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesBuilder;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.metrics.InternalCardinality;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.dataframe.DataFrameAnalyticsConfig;
import org.elasticsearch.xpack.core.ml.dataframe.DataFrameAnalyticsDest;
import org.elasticsearch.xpack.core.ml.dataframe.DataFrameAnalyticsSource;
import org.elasticsearch.xpack.core.ml.dataframe.analyses.Classification;
import org.elasticsearch.xpack.core.ml.dataframe.analyses.DataFrameAnalysis;
import org.elasticsearch.xpack.core.ml.dataframe.analyses.OutlierDetection;
import org.elasticsearch.xpack.core.ml.utils.QueryProvider;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DataFrameDataExtractorFactoryTests extends ESTestCase {

    public void testDestinationPreviewShouldNotReapplySourceQuery() throws Exception {
        var config = config(new OutlierDetection.Builder().build());
        var client = mockAnalyticsClient();
        DataFrameDataExtractorFactory factory = safeAwait(
            listener -> DataFrameDataExtractorFactory.createForDestinationIndex(client, config, listener)
        );
        ESTestCase.<List<String[]>>safeAwait(listener -> factory.newExtractor(false).preview(listener));

        var searchRequestCaptor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(client).execute(same(TransportSearchAction.TYPE), searchRequestCaptor.capture(), any());
        SearchRequest searchRequest = searchRequestCaptor.getValue();
        assertArrayEquals(new String[] { "destination" }, searchRequest.indices());
        var expectedFilter = QueryBuilders.boolQuery().filter(QueryBuilders.matchAllQuery());
        assertThat(searchRequest.source().query(), equalTo(QueryBuilders.boolQuery().filter(expectedFilter)));
    }

    public void testClassificationCardinalityShouldFilterOnlySourceIndex() throws Exception {
        var config = config(new Classification("label"));
        var client = mockAnalyticsClient();
        var detectorFactory = new ExtractedFieldsDetectorFactory(client);
        ESTestCase.<ExtractedFieldsDetector>safeAwait(listener -> detectorFactory.createFromSource(config, listener)).detect();
        ESTestCase.<ExtractedFieldsDetector>safeAwait(listener -> detectorFactory.createFromDest(config, listener)).detect();

        var searchRequestCaptor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(client, times(2)).execute(same(TransportSearchAction.TYPE), searchRequestCaptor.capture(), any());
        List<SearchRequest> requests = searchRequestCaptor.getAllValues();
        SearchRequest source = requests.getFirst();
        assertArrayEquals(new String[] { "source" }, source.indices());
        assertThat(source.source().query(), equalTo(QueryBuilders.rangeQuery("@timestamp").gte("now-1d")));
        SearchRequest destination = requests.getLast();
        assertArrayEquals(new String[] { "destination" }, destination.indices());
        assertThat(destination.source().query(), equalTo(QueryBuilders.matchAllQuery()));
    }

    private static DataFrameAnalyticsConfig config(DataFrameAnalysis analysis) throws IOException {
        var sourceQuery = QueryBuilders.rangeQuery("@timestamp").gte("now-1d");
        return new DataFrameAnalyticsConfig.Builder().setId("relative-time")
            .setSource(new DataFrameAnalyticsSource(new String[] { "source" }, QueryProvider.fromParsedQuery(sourceQuery), null, null))
            .setDest(new DataFrameAnalyticsDest("destination", null))
            .setAnalysis(analysis)
            .build();
    }

    private static Client mockAnalyticsClient() {
        var client = mock(Client.class);
        var threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));

        doAnswer(invocation -> {
            GetSettingsRequest request = invocation.getArgument(1);
            ActionListener<GetSettingsResponse> listener = invocation.getArgument(2);
            listener.onResponse(new GetSettingsResponse(Map.of(request.indices()[0], Settings.EMPTY), Map.of()));
            return null;
        }).when(client).execute(same(GetSettingsAction.INSTANCE), any(), any());

        doAnswer(invocation -> {
            FieldCapabilitiesRequest request = invocation.getArgument(1);
            ActionListener<FieldCapabilitiesResponse> listener = invocation.getArgument(2);
            var feature = new FieldCapabilitiesBuilder("feature", "double").isAggregatable(true).build();
            var label = new FieldCapabilitiesBuilder("label", "integer").isAggregatable(true).build();
            listener.onResponse(
                new FieldCapabilitiesResponse(
                    request.indices(),
                    Map.of("feature", Map.of("double", feature), "label", Map.of("integer", label))
                )
            );
            return null;
        }).when(client).execute(same(TransportFieldCapabilitiesAction.TYPE), any(), any());

        doAnswer(invocation -> {
            SearchRequest request = invocation.getArgument(1);
            ActionListener<SearchResponse> listener = invocation.getArgument(2);
            var response = SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS);
            if (request.source().aggregations() != null) {
                var cardinality = mock(InternalCardinality.class);
                when(cardinality.getName()).thenReturn("label");
                // One label ages out by the time the destination is searched, if the relative range is reapplied.
                boolean filtersDestination = request.indices()[0].equals("destination")
                    && QueryBuilders.rangeQuery("@timestamp").gte("now-1d").equals(request.source().query());
                when(cardinality.getValue()).thenReturn(filtersDestination ? 1L : 2L);
                response.aggregations(InternalAggregations.from(List.of(cardinality)));
            }
            ActionListener.respondAndRelease(listener, response.build());
            return null;
        }).when(client).execute(same(TransportSearchAction.TYPE), any(), any());
        return client;
    }
}
