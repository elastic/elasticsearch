/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.http;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStream;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.logging.ChunkedLoggingStreamTestUtils;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.ByteArray;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestChannel;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.RestResponse;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DefaultRestChannelTests extends ESTestCase {

    private ThreadPool threadPool;
    private Recycler<BytesRef> bigArrays;
    private HttpChannel httpChannel;
    private HttpTracer httpTracer;
    private HttpServerInstrumentation instrumentation;

    @Before
    public void setup() {
        httpChannel = mock(HttpChannel.class);
        threadPool = new TestThreadPool("test");
        bigArrays = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        httpTracer = mock(HttpTracer.class);
        instrumentation = mock(HttpServerInstrumentation.class);
    }

    @After
    public void shutdown() {
        if (threadPool != null) {
            threadPool.shutdownNow();
        }
    }

    public void testResponse() {
        final TestHttpResponse response = executeRequest(Settings.EMPTY, "request-host");
        assertThat(response.content(), equalBytes(testRestResponse().content()));
    }

    public void testCorsEnabledWithoutAllowOrigins() {
        // Set up an HTTP transport with only the CORS enabled setting
        Settings settings = Settings.builder().put(HttpTransportSettings.SETTING_CORS_ENABLED.getKey(), true).build();
        TestHttpResponse response = executeRequest(settings, "request-host");
        assertThat(response.headers().get(CorsHandler.ACCESS_CONTROL_ALLOW_ORIGIN), nullValue());
    }

    public void testCorsEnabledWithAllowOrigins() {
        final String originValue = "remote-host";
        final String pattern;
        if (randomBoolean()) {
            pattern = originValue;
        } else {
            pattern = "/remote-hos.+/";
        }
        // create an HTTP transport with CORS enabled and allow origin configured
        Settings settings = Settings.builder()
            .put(HttpTransportSettings.SETTING_CORS_ENABLED.getKey(), true)
            .put(HttpTransportSettings.SETTING_CORS_ALLOW_ORIGIN.getKey(), pattern)
            .build();
        TestHttpResponse response = executeRequest(settings, originValue, "https://127.0.0.1");
        assertEquals(originValue, response.headers().get(CorsHandler.ACCESS_CONTROL_ALLOW_ORIGIN).get(0));
        assertThat(response.headers().get(CorsHandler.VARY), containsInAnyOrder(CorsHandler.ORIGIN));
    }

    public void testCorsEnabledWithAllowOriginsAndAllowCredentials() {
        final String originValue = "remote-host";
        // create an HTTP transport with CORS enabled and allow origin configured
        Settings settings = Settings.builder()
            .put(HttpTransportSettings.SETTING_CORS_ENABLED.getKey(), true)
            .put(HttpTransportSettings.SETTING_CORS_ALLOW_ORIGIN.getKey(), CorsHandler.ANY_ORIGIN)
            .put(HttpTransportSettings.SETTING_CORS_ALLOW_CREDENTIALS.getKey(), true)
            .build();
        TestHttpResponse response = executeRequest(settings, originValue, "https://127.0.0.1");
        assertEquals(originValue, response.headers().get(CorsHandler.ACCESS_CONTROL_ALLOW_ORIGIN).get(0));
        assertEquals(CorsHandler.ORIGIN, response.headers().get(CorsHandler.VARY).get(0));
        assertEquals("true", response.headers().get(CorsHandler.ACCESS_CONTROL_ALLOW_CREDENTIALS).get(0));
    }

    public void testThatAnyOriginWorks() {
        final String originValue = CorsHandler.ANY_ORIGIN;
        Settings settings = Settings.builder()
            .put(HttpTransportSettings.SETTING_CORS_ENABLED.getKey(), true)
            .put(HttpTransportSettings.SETTING_CORS_ALLOW_ORIGIN.getKey(), originValue)
            .build();
        TestHttpResponse response = executeRequest(settings, originValue, "https://127.0.0.1");
        assertEquals(originValue, response.headers().get(CorsHandler.ACCESS_CONTROL_ALLOW_ORIGIN).get(0));
        assertNull(response.headers().get(CorsHandler.VARY));
    }

    public void testHeadersSet() {
        Settings settings = Settings.builder().build();
        final TestHttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        httpRequest.getHeaders().put(Task.X_OPAQUE_ID_HTTP_HEADER, Collections.singletonList("abc"));
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        HttpHandlingSettings handlingSettings = HttpHandlingSettings.fromSettings(settings);

        // send a response
        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            handlingSettings,
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(settings),
            httpTracer,
            instrumentation
        );
        RestResponse resp = testRestResponse();
        final String customHeader = "custom-header";
        final String customHeaderValue = "xyz";
        resp.addHeader(customHeader, customHeaderValue);
        channel.sendResponse(resp);

        // inspect what was written
        ArgumentCaptor<TestHttpResponse> responseCaptor = ArgumentCaptor.forClass(TestHttpResponse.class);
        verify(httpChannel).sendResponse(responseCaptor.capture(), any());
        TestHttpResponse httpResponse = responseCaptor.getValue();
        Map<String, List<String>> headers = httpResponse.headers();
        assertNull(headers.get("non-existent-header"));
        assertEquals(customHeaderValue, headers.get(customHeader).get(0));
        assertEquals("abc", headers.get(Task.X_OPAQUE_ID_HTTP_HEADER).get(0));
        assertEquals(Integer.toString(resp.content().length()), headers.get(DefaultRestChannel.CONTENT_LENGTH).get(0));
        assertEquals(resp.contentType(), headers.get(DefaultRestChannel.CONTENT_TYPE).get(0));
        assertTrue(headers.containsKey(HttpUtils.DATE));
    }

    public void testNormallyNoConnectionClose() {
        Settings settings = Settings.builder().build();
        final TestHttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        HttpHandlingSettings handlingSettings = HttpHandlingSettings.fromSettings(settings);
        // send a response
        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            handlingSettings,
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(settings),
            httpTracer,
            instrumentation
        );

        RestResponse resp = testRestResponse();
        channel.sendResponse(resp);

        ArgumentCaptor<TestHttpResponse> responseCaptor = ArgumentCaptor.forClass(TestHttpResponse.class);
        verify(httpChannel).sendResponse(responseCaptor.capture(), any());

        TestHttpResponse httpResponse = responseCaptor.getValue();
        Map<String, List<String>> headers = httpResponse.headers();
        assertNull(headers.get(DefaultRestChannel.CONNECTION));
    }

    public void testCookiesSet() {
        Settings settings = Settings.builder().put(HttpTransportSettings.SETTING_HTTP_RESET_COOKIES.getKey(), true).build();
        final TestHttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        httpRequest.getHeaders().put(Task.X_OPAQUE_ID_HTTP_HEADER, Collections.singletonList("abc"));
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        HttpHandlingSettings handlingSettings = HttpHandlingSettings.fromSettings(settings);

        // send a response
        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            handlingSettings,
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(settings),
            httpTracer,
            instrumentation
        );
        channel.sendResponse(testRestResponse());

        // inspect what was written
        ArgumentCaptor<TestHttpResponse> responseCaptor = ArgumentCaptor.forClass(TestHttpResponse.class);
        verify(httpChannel).sendResponse(responseCaptor.capture(), any());
        TestHttpResponse nioResponse = responseCaptor.getValue();
        Map<String, List<String>> headers = nioResponse.headers();
        assertThat(headers.get(DefaultRestChannel.SET_COOKIE), hasItem("cookie"));
        assertThat(headers.get(DefaultRestChannel.SET_COOKIE), hasItem("cookie2"));
    }

    @SuppressWarnings("unchecked")
    public void testReleaseInListener() throws IOException {
        final Settings settings = Settings.builder().build();
        final TestHttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        HttpHandlingSettings handlingSettings = HttpHandlingSettings.fromSettings(settings);

        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            handlingSettings,
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(settings),
            httpTracer,
            instrumentation
        );
        final RestResponse response = new RestResponse(
            RestStatus.INTERNAL_SERVER_ERROR,
            JsonXContent.contentBuilder().startObject().endObject()
        );
        assertThat(response.content(), not(instanceOf(Releasable.class)));

        // ensure we have reserved bytes
        if (randomBoolean()) {
            BytesStream out = channel.bytesOutput();
            assertThat(out, instanceOf(RecyclerBytesStreamOutput.class));
        } else {
            try (XContentBuilder builder = channel.newBuilder()) {
                // do something builder
                builder.startObject().endObject();
            }
        }

        channel.sendResponse(response);
        Class<ActionListener<Void>> listenerClass = (Class<ActionListener<Void>>) (Class) ActionListener.class;
        ArgumentCaptor<ActionListener<Void>> listenerCaptor = ArgumentCaptor.forClass(listenerClass);
        verify(httpChannel).sendResponse(any(), listenerCaptor.capture());
        ActionListener<Void> listener = listenerCaptor.getValue();
        if (randomBoolean()) {
            listener.onResponse(null);
        } else {
            listener.onFailure(new ClosedChannelException());
        }
        // ESTestCase#after will invoke ensureAllArraysAreReleased which will fail if the response content was not released
    }

    @SuppressWarnings("unchecked")
    public void testConnectionClose() throws Exception {
        final Settings settings = Settings.builder().build();
        final HttpRequest httpRequest;
        final boolean brokenRequest = randomBoolean();
        final boolean close = brokenRequest || randomBoolean();
        if (brokenRequest) {
            httpRequest = new TestHttpRequest(
                () -> { throw new IllegalArgumentException("Can't parse HTTP version"); },
                RestRequest.Method.GET,
                "/"
            );
        } else if (randomBoolean()) {
            httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
            if (close) {
                httpRequest.getHeaders().put(DefaultRestChannel.CONNECTION, Collections.singletonList(DefaultRestChannel.CLOSE));
            }
        } else {
            httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_0, RestRequest.Method.GET, "/");
            if (close == false) {
                httpRequest.getHeaders().put(DefaultRestChannel.CONNECTION, Collections.singletonList(DefaultRestChannel.KEEP_ALIVE));
            }
        }
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);

        HttpHandlingSettings handlingSettings = HttpHandlingSettings.fromSettings(settings);

        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            handlingSettings,
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(settings),
            httpTracer,
            instrumentation
        );
        channel.sendResponse(testRestResponse());
        Class<ActionListener<Void>> listenerClass = (Class<ActionListener<Void>>) (Class) ActionListener.class;
        ArgumentCaptor<ActionListener<Void>> listenerCaptor = ArgumentCaptor.forClass(listenerClass);
        verify(httpChannel).sendResponse(any(), listenerCaptor.capture());
        ActionListener<Void> listener = listenerCaptor.getValue();
        if (randomBoolean()) {
            listener.onResponse(null);
        } else {
            listener.onFailure(new ClosedChannelException());
        }
        if (close) {
            verify(httpChannel, times(1)).close();
        } else {
            verify(httpChannel, times(0)).close();
        }
    }

    public void testResponseHeadersFiltering() {
        final HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        final AtomicReference<HttpResponse> responseReference = new AtomicReference<>();
        final DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            httpTracer,
            instrumentation
        );
        doAnswer(invocationOnMock -> {
            ActionListener<?> listener = invocationOnMock.getArgument(1);
            listener.onResponse(null);
            HttpResponse response = invocationOnMock.getArgument(0);
            responseReference.set(response);
            return null;
        }).when(httpChannel).sendResponse(any(HttpResponse.class), anyActionListener());
        for (RestResponse response : List.of(
            new RestResponse(RestStatus.UNAUTHORIZED, "whatever"),
            new RestResponse(RestStatus.FORBIDDEN, "whatever")
        )) {
            try (ThreadContext.StoredContext ignore = threadPool.getThreadContext().newStoredContext()) {
                threadPool.getThreadContext().addResponseHeader("X-elastic-product", "some product response header");
                threadPool.getThreadContext().addResponseHeader("Warning", "some product response header");
                String someRandomResponseHeader = "some-random-response-header-" + randomAlphaOfLength(8);
                threadPool.getThreadContext().addResponseHeader(someRandomResponseHeader, "should transpire to http response");
                channel.sendResponse(response);
                assertThat(responseReference.get().containsHeader(someRandomResponseHeader), is(true));
                assertThat(responseReference.get().containsHeader("X-elastic-product"), is(false));
                assertThat(responseReference.get().containsHeader("Warning"), is(false));
            }
        }
    }

    public void testClusterNameHeaderDisabledByDefault() {
        final TestHttpResponse response = executeRequest(Settings.EMPTY, "localhost");
        assertThat(response.containsHeader(DefaultRestChannel.CLUSTER_NAME_HEADER), is(false));
    }

    public void testClusterNameHeaderEmittedWhenEnabled() {
        final String clusterName = randomAlphaOfLengthBetween(3, 12);
        final TestHttpResponse response = executeRequest(clusterNameHeaderEnabled(clusterName), "localhost");
        assertThat(response.headers().get(DefaultRestChannel.CLUSTER_NAME_HEADER), contains(clusterName));
    }

    public void testClusterNameHeaderWithheldFromUnauthenticatedResponses() {
        final RestResponse unauthenticated = new RestResponse(randomFrom(RestStatus.UNAUTHORIZED, RestStatus.FORBIDDEN), "denied");
        final TestHttpResponse response = executeRequest(
            clusterNameHeaderEnabled(randomAlphaOfLengthBetween(3, 12)),
            null,
            "localhost",
            unauthenticated
        );
        assertThat(response.containsHeader(DefaultRestChannel.CLUSTER_NAME_HEADER), is(false));
    }

    public void testUnsupportedHttpMethod() {
        final boolean close = randomBoolean();
        final HttpRequest.HttpVersion httpVersion = close ? HttpRequest.HttpVersion.HTTP_1_0 : HttpRequest.HttpVersion.HTTP_1_1;
        final String httpConnectionHeaderValue = close ? DefaultRestChannel.CLOSE : DefaultRestChannel.KEEP_ALIVE;
        final RestRequest request = RestRequest.request(parserConfig(), new TestHttpRequest(httpVersion, null, "/") {
            @Override
            public RestRequest.Method method() {
                throw new IllegalArgumentException("test");
            }
        }, httpChannel);
        request.getHttpRequest().getHeaders().put(DefaultRestChannel.CONNECTION, Collections.singletonList(httpConnectionHeaderValue));

        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            request.getHttpRequest(),
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            httpTracer,
            instrumentation
        );

        // ESTestCase#after will invoke ensureAllArraysAreReleased which will fail if the response content was not released
        final BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());
        final ByteArray byteArray = bigArrays.newByteArray(0, false);
        final BytesReference content = new ReleasableBytesReference(BytesReference.fromByteArray(byteArray, 0), byteArray);
        channel.sendResponse(new RestResponse(RestStatus.METHOD_NOT_ALLOWED, RestResponse.TEXT_CONTENT_TYPE, content));

        @SuppressWarnings("unchecked")
        Class<ActionListener<Void>> listenerClass = (Class<ActionListener<Void>>) (Class<?>) ActionListener.class;
        ArgumentCaptor<ActionListener<Void>> listenerCaptor = ArgumentCaptor.forClass(listenerClass);
        verify(httpChannel).sendResponse(any(), listenerCaptor.capture());
        ActionListener<Void> listener = listenerCaptor.getValue();
        if (randomBoolean()) {
            listener.onResponse(null);
        } else {
            listener.onFailure(new ClosedChannelException());
        }
        if (close) {
            verify(httpChannel, times(1)).close();
        } else {
            verify(httpChannel, times(0)).close();
        }
    }

    public void testCloseOnException() {
        final boolean close = randomBoolean();
        final HttpRequest.HttpVersion httpVersion = close ? HttpRequest.HttpVersion.HTTP_1_0 : HttpRequest.HttpVersion.HTTP_1_1;
        final String httpConnectionHeaderValue = close ? DefaultRestChannel.CLOSE : DefaultRestChannel.KEEP_ALIVE;
        final RestRequest request = RestRequest.request(parserConfig(), new TestHttpRequest(httpVersion, null, "/") {
            @Override
            public HttpResponse createResponse(RestStatus status, BytesReference content) {
                throw new IllegalArgumentException("test");
            }
        }, httpChannel);
        request.getHttpRequest().getHeaders().put(DefaultRestChannel.CONNECTION, Collections.singletonList(httpConnectionHeaderValue));

        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            request.getHttpRequest(),
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            httpTracer,
            instrumentation
        );

        // ESTestCase#after will invoke ensureAllArraysAreReleased which will fail if the response content was not released
        final BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());
        final ByteArray byteArray = bigArrays.newByteArray(0, false);
        final BytesReference content = new ReleasableBytesReference(BytesReference.fromByteArray(byteArray, 0), byteArray);

        expectThrows(
            IllegalArgumentException.class,
            () -> channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, content))
        );

        if (close) {
            verify(httpChannel, times(1)).close();
        } else {
            verify(httpChannel, times(0)).close();
        }
    }

    /**
     * Check that when a REST channel sends a response, then it records the HTTP response code and stops the active trace.
     */
    public void testTraceStopped() {
        // Configure the httpChannel mock to call the action listener passed to it when sending a response
        doAnswer(invocationOnMock -> {
            ActionListener<?> listener = invocationOnMock.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(httpChannel).sendResponse(any(HttpResponse.class), anyActionListener());

        var instrumentationEnd = mock(Releasable.class);
        when(instrumentation.prepareEnd(any(), any())).thenReturn(instrumentationEnd);

        executeRequest(Settings.EMPTY, "request-host");

        verify(instrumentation).prepareEnd(argThat(id -> id.getSpanId().startsWith("rest-")), any(RestResponse.class));
        verify(instrumentationEnd).close();
    }

    public void testHandleHeadRequest() {
        HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.HEAD, "/");
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            request.getHttpRequest(),
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            httpTracer,
            instrumentation
        );
        ArgumentCaptor<HttpResponse> requestCaptor = ArgumentCaptor.forClass(HttpResponse.class);
        {
            // non-chunked response
            channel.sendResponse(
                new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, new BytesArray(randomByteArrayOfLength(5)))
            );
            verify(httpChannel).sendResponse(requestCaptor.capture(), any());
            HttpResponse response = requestCaptor.getValue();
            assertThat(response, instanceOf(TestHttpResponse.class));
            assertThat(((TestHttpResponse) response).content().length(), equalTo(0));
        }
        {
            // chunked response
            final var isClosed = new AtomicBoolean();
            channel.sendResponse(RestResponse.chunked(RestStatus.OK, new ChunkedRestResponseBodyPart() {

                @Override
                public boolean isPartComplete() {
                    return false;
                }

                @Override
                public boolean isLastPart() {
                    throw new AssertionError("should not check for end-of-response for HEAD request");
                }

                @Override
                public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                    throw new AssertionError("should not get any continuations for HEAD request");
                }

                @Override
                public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
                    throw new AssertionError("should not try to serialize response body for HEAD request");
                }

                @Override
                public String getResponseContentTypeString() {
                    return RestResponse.TEXT_CONTENT_TYPE;
                }
            }, () -> assertTrue(isClosed.compareAndSet(false, true))));
            @SuppressWarnings("unchecked")
            Class<ActionListener<Void>> listenerClass = (Class<ActionListener<Void>>) (Class<?>) ActionListener.class;
            ArgumentCaptor<ActionListener<Void>> listenerCaptor = ArgumentCaptor.forClass(listenerClass);
            verify(httpChannel, times(2)).sendResponse(requestCaptor.capture(), listenerCaptor.capture());
            HttpResponse response = requestCaptor.getValue();
            assertThat(response, instanceOf(TestHttpResponse.class));
            assertThat(((TestHttpResponse) response).content().length(), equalTo(0));

            ActionListener<Void> listener = listenerCaptor.getValue();
            assertFalse(isClosed.get());
            if (randomBoolean()) {
                listener.onResponse(null);
            } else {
                listener.onFailure(new ClosedChannelException());
            }
            assertTrue(isClosed.get());
        }
    }

    public void testSendsChunkedBodyThatFitsInFirstChunkAsFullResponse() {
        final TestHttpResponse response = executeRequest(
            Settings.EMPTY,
            null,
            "request-host",
            RestResponse.chunked(RestStatus.OK, new OnePartBody("hello"), null)
        );
        assertThat(response.content(), equalBytes(new BytesArray("hello")));
        assertThat(response.headers().get(DefaultRestChannel.CONTENT_LENGTH), contains("5"));
        assertThat(response.headers().get("Transfer-Encoding"), nullValue());
    }

    public void testReleasesFirstChunkOfFullResponseWhenResponseIsSent() {
        final OnePartBody body = new OnePartBody("hello");
        final ActionListener<Void> listener = sendAndCaptureListener(
            new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/"),
            RestResponse.chunked(RestStatus.OK, body, null)
        );
        // the transport still has to write the bytes
        assertThat(body.releases(0), equalTo(0));
        listener.onResponse(null);
        assertThat(body.releases(0), equalTo(1));
    }

    public void testChunkedBodyLargerThanFirstChunkKeepsItsChunksInOrder() throws IOException {
        final OnePartBody body = new OnePartBody("a", "b");
        final AtomicReference<ChunkedRestResponseBodyPart> transportBody = new AtomicReference<>();
        final ActionListener<Void> listener = sendAndCaptureListener(chunkedResponseRequest(transportBody), chunkedResponse(body));

        ArgumentCaptor<TestHttpResponse> responseCaptor = ArgumentCaptor.forClass(TestHttpResponse.class);
        verify(httpChannel).sendResponse(responseCaptor.capture(), any());
        assertThat(responseCaptor.getValue().headers().get("Transfer-Encoding"), contains("chunked"));
        assertThat(responseCaptor.getValue().headers().get(DefaultRestChannel.CONTENT_LENGTH), nullValue());

        // the transport takes each chunk, writes it and releases it
        final ChunkedRestResponseBodyPart part = transportBody.get();
        assertFalse(part.isPartComplete());
        assertThat(takeChunk(part), equalTo("a"));
        assertFalse(part.isPartComplete());
        assertThat(takeChunk(part), equalTo("b"));
        assertTrue(part.isPartComplete());
        assertTrue(part.isLastPart());

        listener.onResponse(null);
        assertThat(body.releases(0), equalTo(1));
    }

    private static String takeChunk(ChunkedRestResponseBodyPart part) throws IOException {
        try (var chunk = part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
            return chunk.utf8ToString();
        }
    }

    public void testReleasesFirstChunkIfTransportNeverTakesIt() {
        final OnePartBody body = new OnePartBody("a", "b");
        final ActionListener<Void> listener = sendAndCaptureListener(
            chunkedResponseRequest(new AtomicReference<>()),
            chunkedResponse(body)
        );
        assertThat(body.releases(0), equalTo(0));
        listener.onFailure(new ClosedChannelException());
        assertThat(body.releases(0), equalTo(1));
    }

    public void testClosesConnectionIfFirstChunkFailsToEncode() {
        final AtomicBoolean responseClosed = new AtomicBoolean();
        final ChunkedRestResponseBodyPart body = new OnePartBody("unused") {
            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
                throw new IOException("simulated");
            }
        };
        final RestRequest request = RestRequest.request(
            parserConfig(),
            new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/"),
            httpChannel
        );
        newChannel(request).sendResponse(RestResponse.chunked(RestStatus.OK, body, () -> responseClosed.set(true)));

        verify(httpChannel).close();
        verify(httpChannel, never()).sendResponse(any(), any());
        assertTrue(responseClosed.get());
    }

    /**
     * A body with one part, which hands out the given chunks in order and counts how often each of them is released.
     */
    private static class OnePartBody implements ChunkedRestResponseBodyPart {

        private final String[] chunks;
        private final int[] releases;
        private int nextChunk;

        OnePartBody(String... chunks) {
            this.chunks = chunks;
            this.releases = new int[chunks.length];
        }

        int releases(int chunk) {
            return releases[chunk];
        }

        @Override
        public boolean isPartComplete() {
            return nextChunk == chunks.length;
        }

        @Override
        public boolean isLastPart() {
            return true;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            throw new AssertionError("a body with one part has no continuation");
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            final int chunk = nextChunk++;
            return new ReleasableBytesReference(new BytesArray(chunks[chunk]), () -> releases[chunk]++);
        }

        @Override
        public String getResponseContentTypeString() {
            return RestResponse.TEXT_CONTENT_TYPE;
        }
    }

    private static RestResponse chunkedResponse(ChunkedRestResponseBodyPart body) {
        return RestResponse.chunked(RestStatus.OK, body, null);
    }

    /**
     * @return a request whose chunked response stores its body in {@code transportBody}, as the transport does to encode it later
     */
    private static HttpRequest chunkedResponseRequest(AtomicReference<ChunkedRestResponseBodyPart> transportBody) {
        return new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/") {
            @Override
            public HttpResponse createResponse(RestStatus status, ChunkedRestResponseBodyPart firstBodyPart) {
                transportBody.set(firstBodyPart);
                return new TestHttpResponse(status, BytesArray.EMPTY);
            }
        };
    }

    private DefaultRestChannel newChannel(RestRequest request) {
        return new DefaultRestChannel(
            httpChannel,
            request.getHttpRequest(),
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            httpTracer,
            instrumentation
        );
    }

    /**
     * Sends {@code restResponse} as the response to {@code httpRequest}.
     *
     * @return the listener that the HTTP channel completes when the response is written or its connection is closed
     */
    private ActionListener<Void> sendAndCaptureListener(HttpRequest httpRequest, RestResponse restResponse) {
        newChannel(RestRequest.request(parserConfig(), httpRequest, httpChannel)).sendResponse(restResponse);
        @SuppressWarnings("unchecked")
        Class<ActionListener<Void>> listenerClass = (Class<ActionListener<Void>>) (Class<?>) ActionListener.class;
        ArgumentCaptor<ActionListener<Void>> listenerCaptor = ArgumentCaptor.forClass(listenerClass);
        verify(httpChannel).sendResponse(any(), listenerCaptor.capture());
        return listenerCaptor.getValue();
    }

    @TestLogging(reason = "Get HttpTracer to output trace logs", value = "org.elasticsearch.http.HttpTracer:TRACE")
    public void testHttpTracerSendResponseSuccess() {
        final SubscribableListener<Void> sendResponseFuture = new SubscribableListener<>();
        final HttpChannel httpChannel = new FakeRestRequest.FakeHttpChannel(InetSocketAddress.createUnresolved("127.0.0.1", 9200)) {
            @Override
            public void sendResponse(HttpResponse response, ActionListener<Void> listener) {
                sendResponseFuture.addListener(listener);
            }
        };

        final HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        final RestRequest restRequest = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        final RestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            restRequest,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            new CorsHandler(CorsHandler.buildConfig(Settings.EMPTY)),
            new HttpTracer(),
            instrumentation
        );

        try (var sendingResponseMockLog = MockLog.capture(HttpTracer.class)) {
            sendingResponseMockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no response should be logged",
                    HttpTracer.class.getName(),
                    Level.TRACE,
                    "[*][*][OK][*][*] sent response to [org.elasticsearch.http.DefaultRestChannelTests$*] success [*]"
                )
            );

            channel.sendResponse(new RestResponse(RestStatus.OK, "ignored"));

            assertThat(sendResponseFuture.isDone(), equalTo(false));
            sendingResponseMockLog.assertAllExpectationsMatched();
        }

        try (var sendingResponseCompleteMockLog = MockLog.capture(HttpTracer.class)) {
            sendingResponseCompleteMockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "response should be logged",
                    HttpTracer.class.getName(),
                    Level.TRACE,
                    "[*][*][OK][*][*] sent response to [org.elasticsearch.http.DefaultRestChannelTests$*] success [true]"
                )
            );

            if (randomBoolean()) {
                sendResponseFuture.onResponse(null);
            } else {
                sendResponseFuture.onFailure(new IOException("test"));
            }

            assertThat(sendResponseFuture.isDone(), equalTo(true));
            sendingResponseCompleteMockLog.assertAllExpectationsMatched();
        }
    }

    @TestLogging(reason = "Get HttpTracer to output trace logs", value = "org.elasticsearch.http.HttpTracer:TRACE")
    public void testHttpTracerSendResponseFailure() {
        final HttpChannel httpChannel = new FakeRestRequest.FakeHttpChannel(InetSocketAddress.createUnresolved("127.0.0.1", 9200)) {
            @Override
            public void sendResponse(HttpResponse response, ActionListener<Void> listener) {
                throw new RuntimeException("send response failed");
            }
        };

        final HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        final RestRequest restRequest = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        final RestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            restRequest,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            new CorsHandler(CorsHandler.buildConfig(Settings.EMPTY)),
            new HttpTracer(),
            instrumentation
        );

        try (var mockLog = MockLog.capture(HttpTracer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "response should be logged with success = false",
                    HttpTracer.class.getName(),
                    Level.TRACE,
                    "[*][*][OK][*][*] sent response to [org.elasticsearch.http.DefaultRestChannelTests$*] success [false]"
                )
            );

            expectThrows(RuntimeException.class, () -> channel.sendResponse(new RestResponse(RestStatus.OK, "ignored")));
            mockLog.assertAllExpectationsMatched();
        }
    }

    @TestLogging(
        reason = "testing trace logging",
        value = HttpTracerTests.HTTP_TRACER_LOGGER + ":TRACE," + HttpTracerTests.HTTP_BODY_TRACER_LOGGER + ":TRACE"
    )
    public void testResponseBodyTracing() {
        doAnswer(invocationOnMock -> {
            ActionListener<?> listener = invocationOnMock.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(httpChannel).sendResponse(any(HttpResponse.class), anyActionListener());

        HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/") {
            @Override
            public HttpResponse createResponse(RestStatus status, ChunkedRestResponseBodyPart firstBodyPart) {
                try (var bso = new BytesStreamOutput()) {
                    writeContent(bso, firstBodyPart);
                    return new TestHttpResponse(status, bso.bytes());
                } catch (IOException e) {
                    return fail(e);
                }
            }

            private static void writeContent(OutputStream bso, ChunkedRestResponseBodyPart content) throws IOException {
                while (content.isPartComplete() == false) {
                    try (var bytes = content.encodeChunk(1 << 14, BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
                        bytes.writeTo(bso);
                    }
                }
                if (content.isLastPart()) {
                    return;
                }
                writeContent(bso, safeAwait(content::getNextPart));
            }
        };

        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);
        DefaultRestChannel channel = new DefaultRestChannel(
            httpChannel,
            request.getHttpRequest(),
            request,
            bigArrays,
            HttpHandlingSettings.fromSettings(Settings.EMPTY),
            threadPool.getThreadContext(),
            CorsHandler.fromSettings(Settings.EMPTY),
            new HttpTracer(),
            instrumentation
        );

        var responseBody = new BytesArray(randomUnicodeOfLengthBetween(1, 100).getBytes(StandardCharsets.UTF_8));
        assertThat(
            ChunkedLoggingStreamTestUtils.getDecodedLoggedBody(
                LogManager.getLogger(HttpTracerTests.HTTP_BODY_TRACER_LOGGER),
                Level.TRACE,
                "[" + request.getRequestId() + "] response body",
                ReferenceDocs.HTTP_TRACER,
                () -> channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, responseBody))
            ),
            equalBytes(responseBody)
        );

        final var parts = new ArrayList<ChunkedRestResponseBodyPart>();
        class TestBodyPart implements ChunkedRestResponseBodyPart {
            boolean isDone;
            final BytesReference thisChunk;
            final BytesReference remainingChunks;
            final int remainingContinuations;

            TestBodyPart(BytesReference content, int remainingContinuations) {
                if (remainingContinuations == 0) {
                    thisChunk = content;
                    remainingChunks = BytesArray.EMPTY;
                } else {
                    var splitAt = between(0, content.length());
                    thisChunk = content.slice(0, splitAt);
                    remainingChunks = content.slice(splitAt, content.length() - splitAt);
                }
                this.remainingContinuations = remainingContinuations;
            }

            @Override
            public boolean isPartComplete() {
                return isDone;
            }

            @Override
            public boolean isLastPart() {
                return remainingContinuations == 0;
            }

            @Override
            public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
                final var continuation = new TestBodyPart(remainingChunks, remainingContinuations - 1);
                parts.add(continuation);
                listener.onResponse(continuation);
            }

            @Override
            public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
                assertFalse(isDone);
                isDone = true;
                return ReleasableBytesReference.wrap(thisChunk);
            }

            @Override
            public String getResponseContentTypeString() {
                return RestResponse.TEXT_CONTENT_TYPE;
            }
        }

        final var isClosed = new AtomicBoolean();
        final var firstPart = new TestBodyPart(responseBody, between(0, 3));
        parts.add(firstPart);
        assertThat(
            ChunkedLoggingStreamTestUtils.getDecodedLoggedBody(
                LogManager.getLogger(HttpTracerTests.HTTP_BODY_TRACER_LOGGER),
                Level.TRACE,
                "[" + request.getRequestId() + "] response body",
                ReferenceDocs.HTTP_TRACER,
                () -> channel.sendResponse(RestResponse.chunked(RestStatus.OK, firstPart, () -> {
                    assertTrue(isClosed.compareAndSet(false, true));
                    for (int i = 0; i < parts.size(); i++) {
                        assertTrue("isPartComplete " + i, parts.get(i).isPartComplete());
                        assertEquals("isLastPart " + i, i == parts.size() - 1, parts.get(i).isLastPart());
                    }
                }))
            ),
            equalBytes(responseBody)
        );

        assertTrue(isClosed.get());
    }

    private TestHttpResponse executeRequest(final Settings settings, final String host) {
        return executeRequest(settings, null, host);
    }

    private TestHttpResponse executeRequest(final Settings settings, final String originValue, final String host) {
        return executeRequest(settings, originValue, host, testRestResponse());
    }

    private TestHttpResponse executeRequest(
        final Settings settings,
        final String originValue,
        final String host,
        final RestResponse restResponse
    ) {
        HttpRequest httpRequest = new TestHttpRequest(HttpRequest.HttpVersion.HTTP_1_1, RestRequest.Method.GET, "/");
        if (originValue != null) {
            httpRequest.getHeaders().put(CorsHandler.ORIGIN, Collections.singletonList(originValue));
        }
        httpRequest.getHeaders().put(CorsHandler.HOST, Collections.singletonList(host));
        final RestRequest request = RestRequest.request(parserConfig(), httpRequest, httpChannel);

        HttpHandlingSettings httpHandlingSettings = HttpHandlingSettings.fromSettings(settings);
        RestChannel channel = new DefaultRestChannel(
            httpChannel,
            httpRequest,
            request,
            bigArrays,
            httpHandlingSettings,
            threadPool.getThreadContext(),
            new CorsHandler(CorsHandler.buildConfig(settings)),
            httpTracer,
            instrumentation
        );
        channel.sendResponse(restResponse);

        // get the response
        ArgumentCaptor<TestHttpResponse> responseCaptor = ArgumentCaptor.forClass(TestHttpResponse.class);
        verify(httpChannel, atLeastOnce()).sendResponse(responseCaptor.capture(), any());
        return responseCaptor.getValue();
    }

    private static Settings clusterNameHeaderEnabled(final String clusterName) {
        return Settings.builder()
            .put(HttpTransportSettings.SETTING_HTTP_CLUSTER_NAME_HEADER_ENABLED.getKey(), true)
            .put(ClusterName.CLUSTER_NAME_SETTING.getKey(), clusterName)
            .build();
    }

    private static RestResponse testRestResponse() {
        return new RestResponse(RestStatus.OK, "content");
    }
}
