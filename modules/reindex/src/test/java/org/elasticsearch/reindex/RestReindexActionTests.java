/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexFeatures;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.reindex.AbstractBulkByPaginatedSearchRequest;
import org.elasticsearch.index.reindex.ReindexRequest;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static java.util.Collections.singletonMap;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class RestReindexActionTests extends RestActionTestCase {

    private RestReindexAction action;
    private boolean relocateOnShutdownFeatureEnabled = true;

    @Before
    public void setUpAction() {
        action = new RestReindexAction(
            nf -> (nf.equals(ReindexPlugin.RELOCATE_ON_SHUTDOWN_NODE_FEATURE) && relocateOnShutdownFeatureEnabled)
                || (nf.equals(IndexFeatures.SLICE_INDEXING) && SliceIndexing.SLICE_FEATURE_FLAG.isEnabled()),
            CrossProjectModeDecider.NOOP
        );
        controller().registerHandler(action);
    }

    public void testPipelineQueryParameterIsError() throws IOException {
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("pipeline", "doesn't matter")).build();
        Exception e = expectThrows(IllegalArgumentException.class, () -> action.buildRequest(restRequest));

        assertEquals("_reindex doesn't support [pipeline] as a query parameter. Specify it in the [dest] object instead.", e.getMessage());
    }

    public void testSetScrollTimeout_default() throws IOException {
        FakeRestRequest restRequest = buildSimpleRequest().build();
        ReindexRequest request = action.buildRequest(restRequest);
        assertEquals(AbstractBulkByPaginatedSearchRequest.DEFAULT_SCROLL_TIMEOUT, request.getScrollTime());
    }

    public void testSetScrollTimeout_fromParameter() throws IOException {
        FakeRestRequest requestBuilder = buildSimpleRequest().withParams(singletonMap("scroll", "10m")).build();
        ReindexRequest request = action.buildRequest(requestBuilder);
        assertEquals("10m", request.getScrollTime().toString());
    }

    public void testDestSliceParsedWhenFeatureFlagEnabled() throws IOException {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = action.buildRequest(buildRequestWithBody("""
            {
              "source": {
                "index": "source"
              },
              "dest": {
                "index": "dest",
                "_slice": "s1"
              }
            }
            """));
        assertEquals("s1", request.getDestination().routing());
        assertTrue(request.getDestination().isRoutingFromSlice());
    }

    public void testSourceSliceParsedWhenFeatureFlagEnabled() throws IOException {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        ReindexRequest request = action.buildRequest(buildRequestWithBody("""
            {
              "source": {
                "index": "source",
                "_slice": "tenant-a"
              },
              "dest": {
                "index": "dest"
              }
            }
            """));
        assertEquals("tenant-a", request.getSearchRequest().searchSlice());
        assertTrue(request.getSearchRequest().isRoutingFromSlice());
    }

    public void testDestSliceRejectedWhenFeatureFlagDisabled() throws IOException {
        assumeFalse("slice indexing feature flag must be disabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> action.buildRequest(buildRequestWithBody("""
            {
              "source": {
                "index": "source"
              },
              "dest": {
                "index": "dest",
                "_slice": "s1"
              }
            }
            """)));
        assertThat(e.getMessage(), containsString("failed to parse field"));
        assertThat(e.getCause().getMessage(), containsString("failed to parse field"));
        assertThat(e.getCause().getCause().getMessage(), equalTo("request does not support [" + SliceIndexing.FIELD_NAME + "]"));
    }

    public void testFilterSource() throws IOException {
        final FakeRestRequest.Builder requestBuilder = new FakeRestRequest.Builder(xContentRegistry());
        final var body = """
            {
              "source" : {
                "index": "photos",
                "remote" : {
                  "host": "https://bugle.example.net:2400/",
                  "username": "peter.parker",
                  "password": "mj4ever!",
                  "headers": {
                    "X-Hero-Name": "spiderman"
                  }
                }
              },
              "dest": {
                "index": "webshots"
              }
            }
            """;
        requestBuilder.withContent(new BytesArray(body), XContentType.JSON);

        final FakeRestRequest restRequest = requestBuilder.build();
        ReindexRequest request = action.buildRequest(restRequest);

        // Check that the request parsed correctly
        assertThat(request.getRemoteInfo().getScheme(), equalTo("https"));
        assertThat(request.getRemoteInfo().getHost(), equalTo("bugle.example.net"));
        assertThat(request.getRemoteInfo().getPort(), equalTo(2400));
        assertThat(request.getRemoteInfo().getUsername(), equalTo("peter.parker"));
        assertThat(request.getRemoteInfo().getPassword(), equalTo("mj4ever!"));
        assertThat(request.getRemoteInfo().getHeaders(), hasEntry("X-Hero-Name", "spiderman"));
        assertThat(request.getRemoteInfo().getHeaders(), aMapWithSize(1));

        final RestRequest filtered = action.getFilteredRequest(restRequest);
        assertToXContentEquivalent(new BytesArray("""
            {
              "source" : {
                "index": "photos",
                "remote" : {
                  "host": "https://bugle.example.net:2400/",
                  "username": "peter.parker",
                  "password": "::es-redacted::",
                  "headers": {
                    "X-Hero-Name": "::es-redacted::"
                  }
                }
              },
              "dest": {
                "index": "webshots"
              }
            }
            """), filtered.content(), XContentType.JSON);
    }

    public void testUnfilteredSource() throws IOException {
        final FakeRestRequest.Builder requestBuilder = new FakeRestRequest.Builder(xContentRegistry());
        final var empty1 = "";
        final var empty2 = "{}";
        final var nonRemote = """
                {
                  "source" : { "index": "your-index" },
                  "dest" : { "index": "my-index" }
                }
            """;
        final var noCredentials = """
            {
              "source" : {
                "index": "remote-index",
                "remote" : {
                  "host": "https://es.example.net:12345/",
                  "headers": {}
                }
              },
              "dest": {
                "index": "my-index"
              }
            }
            """;
        for (String body : List.of(empty1, empty2, nonRemote, noCredentials)) {
            final BytesArray bodyAsBytes = new BytesArray(body);
            requestBuilder.withContent(bodyAsBytes, XContentType.JSON);
            final FakeRestRequest restRequest = requestBuilder.build();
            final RestRequest filtered = action.getFilteredRequest(restRequest);
            assertToXContentEquivalent(bodyAsBytes, filtered.content(), XContentType.JSON);
        }
    }

    public void testFilteringBadlyStructureSourceIsSafe() throws IOException {
        final FakeRestRequest.Builder requestBuilder = new FakeRestRequest.Builder(xContentRegistry());
        final var remoteAsString = """
            {
              "source" : {
                "index": "remote-index",
                "remote" : "https://es.example.net:12345/"
              },
              "dest": {
                "index": "my-index"
              }
            }
            """;
        final var passwordAsNumber = """
            {
              "source" : {
                "index": "remote-index",
                "remote" : {
                  "host": "https://es.example.net:12345/",
                  "username": "skroob",
                  "password": 12345
                }
              },
              "dest": {
                "index": "my-index"
              }
            }
            """;
        final var headersAsList = """
            {
              "source" : {
                "index": "remote-index",
                "remote" : {
                  "host": "https://es.example.net:12345/",
                  "headers": [ "bogus" ]
                }
              },
              "dest": {
                "index": "my-index"
              }
            }
            """;
        for (String body : List.of(remoteAsString, passwordAsNumber, headersAsList)) {
            final BytesArray bodyAsBytes = new BytesArray(body);
            requestBuilder.withContent(bodyAsBytes, XContentType.JSON);
            final FakeRestRequest restRequest = requestBuilder.build();

            final RestRequest filtered = action.getFilteredRequest(restRequest);
            assertThat(filtered, notNullValue());

            // We will redacted some parts of these bodies, so just check that they end up as valid JSON with the right top level fields
            final Map<String, Object> filteredMap = XContentHelper.convertToMap(filtered.content(), false, XContentType.JSON).v2();
            assertThat(filteredMap, notNullValue());
            assertThat(filteredMap, hasKey("source"));
            assertThat(filteredMap, hasKey("dest"));
        }
    }

    public void testAsynchronousRequest_eligibleForRelocationOnShutdown() throws IOException {
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("wait_for_completion", "false")).build();
        ReindexRequest reindexRequest = action.buildRequest(restRequest);
        assertThat(reindexRequest.isEligibleForRelocationOnShutdown(), is(true));
    }

    public void testSynchronousRequest_notEligibleForRelocationOnShutdown() throws IOException {
        FakeRestRequest restRequest = buildSimpleRequest().build(); // wait_for_completion defaults to true
        ReindexRequest reindexRequest = action.buildRequest(restRequest);
        assertThat(reindexRequest.isEligibleForRelocationOnShutdown(), is(false));
    }

    public void testRelocationOnShutdownFeatureDisabled() throws IOException {
        relocateOnShutdownFeatureEnabled = false;
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("wait_for_completion", "false")).build();
        ReindexRequest reindexRequest = action.buildRequest(restRequest);
        assertThat(reindexRequest.isEligibleForRelocationOnShutdown(), is(false));
    }

    /**
     * Assert the bulk_max_size parameter is read as a byte size onto the request.
     */
    public void testParsesBulkMaxSize() throws IOException {
        int megabytes = between(1, 100);
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("bulk_max_size", megabytes + "mb")).build();
        ReindexRequest request = buildWithCommonOptions(restRequest);
        assertThat(request.getBulkMaxSize(), equalTo(ByteSizeValue.ofMb(megabytes)));
    }

    public void testAbsentBulkMaxSizeLeavesNull() throws IOException {
        ReindexRequest request = buildWithCommonOptions(buildSimpleRequest().build());
        assertThat(request.getBulkMaxSize(), nullValue());
    }

    /**
     * Assert a bulk_max_size that isn't a size is rejected as a bad request when the request is built.
     */
    public void testUnparseableBulkMaxSizeIsABadRequest() throws IOException {
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("bulk_max_size", "abc")).build();
        ElasticsearchParseException e = expectThrows(ElasticsearchParseException.class, () -> buildWithCommonOptions(restRequest));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("[bulk_max_size]"));
        assertThat(e.getMessage(), containsString("[abc]"));
    }

    /**
     * Assert zero and -1 are read onto the request but fail its validation, which the transport action turns into a 400.
     */
    public void testZeroAndMinusOneBulkMaxSizeFailValidation() throws IOException {
        String value = randomFrom("0", "-1");
        FakeRestRequest restRequest = buildSimpleRequest().withParams(singletonMap("bulk_max_size", value)).build();
        ActionRequestValidationException e = buildWithCommonOptions(restRequest).validate();
        assertThat(e, notNullValue());
        assertThat(e.validationErrors().size(), equalTo(1));
        assertThat(e.validationErrors().get(0), containsString("bulkMaxSize must be greater than 0 if it is set but it was ["));
    }

    private ReindexRequest buildWithCommonOptions(FakeRestRequest restRequest) throws IOException {
        return action.setCommonOptions(restRequest, action.buildRequest(restRequest));
    }

    private FakeRestRequest.Builder buildSimpleRequest() throws IOException {
        FakeRestRequest.Builder request = new FakeRestRequest.Builder(xContentRegistry());
        try (XContentBuilder body = JsonXContent.contentBuilder().prettyPrint()) {
            body.startObject();
            {
                body.startObject("source");
                {
                    body.field("index", "source");
                }
                body.endObject();
                body.startObject("dest");
                {
                    body.field("index", "dest");
                }
                body.endObject();
            }
            body.endObject();
            request.withContent(BytesReference.bytes(body), body.contentType());
        }
        return request;
    }

    private FakeRestRequest buildRequestWithBody(String body) {
        return new FakeRestRequest.Builder(xContentRegistry()).withContent(new BytesArray(body), XContentType.JSON).build();
    }
}
