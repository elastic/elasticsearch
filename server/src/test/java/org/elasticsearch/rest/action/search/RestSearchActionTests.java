/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.rest.action.search;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.suggest.SuggestBuilder;
import org.elasticsearch.search.suggest.term.TermSuggestionBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.usage.UsageService;
import org.junit.Before;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertArrayEquals;
import static org.mockito.Mockito.mock;

public final class RestSearchActionTests extends RestActionTestCase {
    private RestSearchAction action;

    @Before
    public void setUpAction() {
        action = new RestSearchAction(new UsageService().getSearchUsageHolder(), nf -> false, CrossProjectModeDecider.NOOP);
        controller().registerHandler(action);
        verifyingClient.setExecuteVerifier((actionType, request) -> mock(SearchResponse.class));
        verifyingClient.setExecuteAndReturnTaskVerifier((actionType, request) -> mock(SearchResponse.class));
    }

    /**
     * The "enable_fields_emulation" flag on search requests is a no-op but should not raise an error
     */
    public void testEnableFieldsEmulationNoErrors() throws Exception {
        Map<String, String> params = new HashMap<>();
        params.put("enable_fields_emulation", "true");

        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/some_index/_search")
            .withParams(params)
            .build();

        action.handleRequest(request, new FakeRestChannel(request, randomBoolean()), verifyingClient);
    }

    public void testDispatchPathSliceSearch() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        SetOnce<SearchRequest> executed = new SetOnce<>();
        verifyingClient.setExecuteAndReturnTaskVerifier((actionType, request) -> {
            executed.set((SearchRequest) request);
            return mock(SearchResponse.class);
        });
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/some_index/tenant-a/_search")
            .build();

        FakeRestChannel channel = new FakeRestChannel(request, true);
        controller().dispatchRequest(request, channel, verifyingClient.threadPool().getThreadContext());

        assertNotNull(
            "search request was not executed: "
                + (channel.capturedResponse() == null ? "no response" : channel.capturedResponse().content().utf8ToString()),
            executed.get()
        );
        assertArrayEquals(new String[] { "some_index" }, executed.get().indices());
        assertEquals("tenant-a", executed.get().routing());
        assertTrue(executed.get().isRoutingFromSlice());
    }

    public void testValidateSearchRequest() {
        {
            Map<String, String> params = new HashMap<>();
            params.put("rest_total_hits_as_int", "true");

            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
                .withPath("/some_index/_search")
                .withParams(params)
                .build();

            SearchRequest searchRequest = new SearchRequest();
            searchRequest.source(new SearchSourceBuilder().trackTotalHitsUpTo(100));

            Exception ex = expectThrows(
                IllegalArgumentException.class,
                () -> RestSearchAction.validateSearchRequest(request, searchRequest)
            );
            assertEquals("[rest_total_hits_as_int] cannot be used if the tracking of total hits is not accurate, got 100", ex.getMessage());
        }
        {
            Map<String, String> params = new HashMap<>();
            params.put("search_type", randomFrom(SearchType.values()).name());

            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
                .withPath("/some_index/_search")
                .withParams(params)
                .build();

            SearchRequest searchRequest = new SearchRequest();
            KnnSearchBuilder knnSearch = new KnnSearchBuilder("vector", new float[] { 1, 1, 1 }, 10, 100, 10f, null, null);
            searchRequest.source(new SearchSourceBuilder().knnSearch(List.of(knnSearch)));

            Exception ex = expectThrows(
                IllegalArgumentException.class,
                () -> RestSearchAction.validateSearchRequest(request, searchRequest)
            );
            assertEquals(
                "cannot set [search_type] when using [knn] search, since the search type is determined automatically",
                ex.getMessage()
            );
        }
    }

    /**
     * Using an illegal search type on the request should throw an error
     */
    public void testIllegalSearchType() {
        Map<String, String> params = new HashMap<>();
        params.put("search_type", "some_search_type");

        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/some_index/_search")
            .withParams(params)
            .build();

        Exception ex = expectThrows(IllegalArgumentException.class, () -> action.prepareRequest(request, verifyingClient));
        assertEquals("No search type for [some_search_type]", ex.getMessage());
    }

    public void testParseSuggestParameters() {
        assertNull(RestSearchAction.parseSuggestUrlParameters(new FakeRestRequest()));

        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withParams(
            Map.of("suggest_field", "field", "suggest_text", "text", "suggest_size", "3", "suggest_mode", "missing")
        ).build();
        SuggestBuilder suggestBuilder = RestSearchAction.parseSuggestUrlParameters(request);
        TermSuggestionBuilder builder = (TermSuggestionBuilder) suggestBuilder.getSuggestions().get("field");
        assertNotNull(builder);
        assertEquals("text", builder.text());
        assertEquals("field", builder.field());
        assertEquals(3, builder.size().intValue());
        assertEquals(TermSuggestionBuilder.SuggestMode.MISSING, builder.suggestMode());
    }

    public void testParseSuggestParametersWithoutSuggestMode() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withParams(
            Map.of("suggest_field", "field", "suggest_text", "text")
        ).build();
        SuggestBuilder suggestBuilder = RestSearchAction.parseSuggestUrlParameters(request);
        TermSuggestionBuilder builder = (TermSuggestionBuilder) suggestBuilder.getSuggestions().get("field");
        assertNotNull(builder);
        assertEquals("text", builder.text());
        assertEquals("field", builder.field());
        assertEquals(5, builder.size().intValue());
        assertEquals(TermSuggestionBuilder.SuggestMode.MISSING, builder.suggestMode());
    }

    public void testParseSuggestParametersError() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withParams(
            Map.of("suggest_text", "text", "suggest_size", "3", "suggest_mode", "missing")
        ).build();
        IllegalArgumentException iae = expectThrows(
            IllegalArgumentException.class,
            () -> RestSearchAction.parseSuggestUrlParameters(request)
        );
        assertEquals(
            "request [/] contains parameters [suggest_text, suggest_size, suggest_mode] but missing 'suggest_field' parameter.",
            iae.getMessage()
        );
    }

    public void testParseSearchRequestWithPathMultiSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/my-index/tenant-a,tenant-b/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "tenant-a,tenant-b"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        parsePathSliceSearchRequest(searchRequest, request);
        assertEquals("tenant-a,tenant-b", searchRequest.routing());
        assertTrue(searchRequest.isRoutingFromSlice());
        assertEquals("tenant-a,tenant-b", searchRequest.searchSlice());
    }

    public void testParseSearchRequestRejectsRoutingAndSliceTogether() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/my-index/tenant-a/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "s1", "routing", "r1"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> parsePathSliceSearchRequest(searchRequest, request)
        );
        assertEquals("[routing] is not allowed together with [_slice]", e.getMessage());
    }

    /**
     * The slice of the {@code pit} object scopes the search, whichever entry point parsed the source.
     */
    public void testApplyPointInTimeSlice() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        SearchRequest searchRequest = pointInTimeSearch("tenant-a,tenant-b");
        RestSearchAction.applyPointInTimeSlice(searchRequest);
        assertTrue(searchRequest.isRoutingFromSlice());
        assertEquals("tenant-a,tenant-b", searchRequest.searchSlice());

        // the same slice given on the request as well, as a multi search header does
        SearchRequest sameSlice = pointInTimeSearch("tenant-a");
        sameSlice.searchSlice("tenant-a");
        RestSearchAction.applyPointInTimeSlice(sameSlice);
        assertEquals("tenant-a", sameSlice.searchSlice());

        // without a slice in the pit object the request is left as it is
        SearchRequest noPitSlice = pointInTimeSearch(null);
        RestSearchAction.applyPointInTimeSlice(noPitSlice);
        assertFalse(noPitSlice.isRoutingFromSlice());
        assertNull(noPitSlice.routing());

        SearchRequest noPit = new SearchRequest().source(new SearchSourceBuilder());
        RestSearchAction.applyPointInTimeSlice(noPit);
        assertFalse(noPit.isRoutingFromSlice());
    }

    public void testApplyPointInTimeSliceRejectsConflicts() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        SearchRequest withRouting = pointInTimeSearch("tenant-a");
        withRouting.routing("r1");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RestSearchAction.applyPointInTimeSlice(withRouting)
        );
        assertEquals("[routing] is not allowed together with [_slice]", e.getMessage());

        SearchRequest otherSlice = pointInTimeSearch("tenant-a");
        otherSlice.searchSlice("tenant-b");
        e = expectThrows(IllegalArgumentException.class, () -> RestSearchAction.applyPointInTimeSlice(otherSlice));
        assertEquals("[_slice] of the request [tenant-b] differs from the [_slice] of its point in time [tenant-a]", e.getMessage());

        SearchRequest invalidSlice = pointInTimeSearch("_all");
        e = expectThrows(IllegalArgumentException.class, () -> RestSearchAction.applyPointInTimeSlice(invalidSlice));
        assertThat(e.getMessage(), containsString("invalid [_slice] value [_all]"));
    }

    private static SearchRequest pointInTimeSearch(String pitSlice) {
        PointInTimeBuilder pit = new PointInTimeBuilder(new BytesArray("pit-id")).setSearchSlice(pitSlice);
        return new SearchRequest().source(new SearchSourceBuilder().pointInTimeBuilder(pit));
    }

    public void testParseSearchRequestRejectsPathSliceWhenFeatureDisabled() {
        assumeFalse("slice indexing feature flag must be disabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/my-index/tenant-a/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "s1"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> parsePathSliceSearchRequest(searchRequest, request)
        );
        assertEquals("request does not support [_slice]", e.getMessage());
    }

    public void testParseSearchRequestAllowsPathSliceWithPointInTime() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/my-index/s1/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "s1"))
            .build();
        SearchRequest searchRequest = new SearchRequest().source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(BytesArray.EMPTY))
        );
        parsePathSliceSearchRequest(searchRequest, request);
        assertEquals("s1", searchRequest.routing());
        assertTrue(searchRequest.isRoutingFromSlice());
        assertEquals("s1", searchRequest.searchSlice());
    }

    public void testParseSearchRequestWithPathSlice() throws Exception {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/my-index/tenant-a/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "tenant-a"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        parsePathSliceSearchRequest(searchRequest, request);
        assertArrayEquals(new String[] { "my-index" }, searchRequest.indices());
        assertEquals("tenant-a", searchRequest.routing());
        assertTrue(searchRequest.isRoutingFromSlice());
        assertEquals("tenant-a", searchRequest.searchSlice());
    }

    public void testPathSliceSearchRouteIsRegistered() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        assertTrue(
            "path slice search route must be registered",
            action.routes().stream().anyMatch(route -> route.getPath().equals("/{index}/{_slice}/_search"))
        );
    }

    public void testParseSearchRequestOnNamespacedPluginRoute() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_prefix/my-index/_search")
            .withParams(Map.of("index", "my-index", "routing", "r1"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(searchRequest, request, null, nf -> false, size -> searchRequest.source().size(size));
        assertArrayEquals(new String[] { "my-index" }, searchRequest.indices());
        assertEquals("r1", searchRequest.routing());
        assertFalse(searchRequest.isRoutingFromSlice());
    }

    public void testParseSearchRequestOnNamespacedPluginRouteIgnoresSliceParam() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/prefix/my-index/_search")
            .withParams(Map.of("index", "my-index", SliceIndexing.FIELD_NAME, "my-index"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(searchRequest, request, null, nf -> false, size -> searchRequest.source().size(size));
        assertNull(searchRequest.routing());
        assertFalse(searchRequest.isRoutingFromSlice());
    }

    private static void parsePathSliceSearchRequest(SearchRequest searchRequest, RestRequest request) throws IOException {
        RestSearchAction.parseSearchRequest(
            searchRequest,
            request,
            null,
            nf -> false,
            size -> searchRequest.source().size(size),
            null,
            Optional.empty(),
            true
        );
    }

    public void testParseSearchRequestDefaultsMrtToFalseInCps() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_search")
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(
            searchRequest,
            request,
            null,
            nf -> false,
            size -> searchRequest.source().size(size),
            null,
            Optional.of(true)
        );
        assertFalse(searchRequest.isCcsMinimizeRoundtrips());
    }

    public void testParseSearchRequestRejectsMrtTrueWithPitInCps() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_search")
            .withParams(Map.of("ccs_minimize_roundtrips", "true"))
            .build();
        SearchRequest searchRequest = new SearchRequest().source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(BytesArray.EMPTY))
        );
        ActionRequestValidationException ex = expectThrows(
            ActionRequestValidationException.class,
            () -> RestSearchAction.parseSearchRequest(
                searchRequest,
                request,
                null,
                nf -> false,
                size -> searchRequest.source().size(size),
                null,
                Optional.of(true)
            )
        );
        assertThat(ex.getMessage(), containsString("[ccs_minimize_roundtrips] cannot be used with point in time"));
        assertFalse(searchRequest.isCcsMinimizeRoundtrips());
    }

    public void testParseSearchRequestIgnoresMrtParamInCps() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_search")
            .withParams(Map.of("ccs_minimize_roundtrips", "true"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(
            searchRequest,
            request,
            null,
            nf -> false,
            size -> searchRequest.source().size(size),
            null,
            Optional.of(true)
        );
        assertFalse(searchRequest.isCcsMinimizeRoundtrips());
        assertWarnings(SearchParamsParser.MRT_SET_IN_CPS_WARN);
    }

    public void testParseSearchRequestDefaultsMrtToTrueOutsideCps() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_search")
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(
            searchRequest,
            request,
            null,
            nf -> false,
            size -> searchRequest.source().size(size),
            null,
            Optional.of(false)
        );
        assertTrue(searchRequest.isCcsMinimizeRoundtrips());
    }

    public void testParseSearchRequestUsesProvidedMrtOutsideCps() throws Exception {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.GET)
            .withPath("/_search")
            .withParams(Map.of("ccs_minimize_roundtrips", "false"))
            .build();
        SearchRequest searchRequest = new SearchRequest();
        RestSearchAction.parseSearchRequest(
            searchRequest,
            request,
            null,
            nf -> false,
            size -> searchRequest.source().size(size),
            null,
            Optional.of(false)
        );
        assertFalse(searchRequest.isCcsMinimizeRoundtrips());
    }
}
