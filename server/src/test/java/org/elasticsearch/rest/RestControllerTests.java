/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.MapMessage;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.io.stream.BytesStream;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.MockAppender;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.BoundTransportAddress;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ParsedContentReservation;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.http.HttpBody;
import org.elasticsearch.http.HttpHeadersValidationException;
import org.elasticsearch.http.HttpInfo;
import org.elasticsearch.http.HttpRequest;
import org.elasticsearch.http.HttpResponse;
import org.elasticsearch.http.HttpServerTransport;
import org.elasticsearch.http.HttpStats;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.rest.RestHandler.Route;
import org.elasticsearch.rest.action.RestToXContentListener;
import org.elasticsearch.rest.action.search.RestMultiSearchAction;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.yaml.YamlXContent;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.rest.RestController.ELASTIC_PRODUCT_HTTP_HEADER;
import static org.elasticsearch.rest.RestController.ELASTIC_PRODUCT_HTTP_HEADER_VALUE;
import static org.elasticsearch.rest.RestController.HANDLER_NAME_KEY;
import static org.elasticsearch.rest.RestController.REQUEST_METHOD_KEY;
import static org.elasticsearch.rest.RestController.STATUS_CODE_KEY;
import static org.elasticsearch.rest.RestRequest.Method.DELETE;
import static org.elasticsearch.rest.RestRequest.Method.GET;
import static org.elasticsearch.rest.RestRequest.Method.OPTIONS;
import static org.elasticsearch.rest.RestRequest.Method.POST;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RestControllerTests extends ESTestCase {

    private static final ByteSizeValue BREAKER_LIMIT = ByteSizeValue.ofBytes(20);
    private CircuitBreaker inFlightRequestsBreaker;
    private RestController restController;
    private HierarchyCircuitBreakerService circuitBreakerService;
    private UsageService usageService;
    private TestThreadPool threadPool;
    private NodeClient client;
    private HttpServerInstrumentation instrumentation;
    private LongCounter requestsCounter;
    private TelemetryProvider telemetryProvider;
    private List<RestRequest.Method> methodList;

    @Before
    public void setup() {
        circuitBreakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.builder()
                .put(HierarchyCircuitBreakerService.IN_FLIGHT_REQUESTS_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), BREAKER_LIMIT)
                // We want to have reproducible results in this test, hence we disable real memory usage accounting
                .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
                .build(),
            Collections.emptyList(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        usageService = new UsageService();
        // we can do this here only because we know that we don't adjust breaker settings dynamically in the test
        inFlightRequestsBreaker = circuitBreakerService.getBreaker(CircuitBreaker.IN_FLIGHT_REQUESTS);

        HttpServerTransport httpServerTransport = new TestHttpServerTransport();
        threadPool = createThreadPool();
        client = new NoOpNodeClient(threadPool);
        instrumentation = mock(HttpServerInstrumentation.class);
        requestsCounter = mock(LongCounter.class);
        telemetryProvider = mock(TelemetryProvider.class);
        var mockMeterRegister = mock(MeterRegistry.class);
        when(telemetryProvider.getHttpServerInstrumentation()).thenReturn(instrumentation);
        when(telemetryProvider.getMeterRegistry()).thenReturn(mockMeterRegister);
        when(mockMeterRegister.registerLongCounter(eq(RestController.METRIC_REQUESTS_TOTAL), anyString(), anyString())).thenReturn(
            requestsCounter
        );

        restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        restController.registerHandler(
            new Route(GET, "/"),
            (request, channel, client) -> channel.sendResponse(
                new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
            )
        );
        restController.registerHandler(
            new Route(GET, "/error"),
            (request, channel, client) -> { throw new IllegalArgumentException("test error"); }
        );
        httpServerTransport.start();
        methodList = Arrays.stream(RestRequest.Method.values()).filter(m -> m != OPTIONS).toList();
    }

    @After
    public void teardown() throws IOException {
        IOUtils.close(threadPool);
    }

    public void testApplyProductSpecificResponseHeaders() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        // the rest controller relies on the caller to stash the context, so we should expect these values here as we didn't stash the
        // context in this test
        List<String> expectedProductResponseHeader = new ArrayList<>();
        expectedProductResponseHeader.add(ELASTIC_PRODUCT_HTTP_HEADER_VALUE);
        assertEquals(expectedProductResponseHeader, threadContext.getResponseHeaders().getOrDefault(ELASTIC_PRODUCT_HTTP_HEADER, null));
    }

    public void testRequestWithDisallowedMultiValuedHeader() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        Set<RestHeaderDefinition> headers = new HashSet<>(
            Arrays.asList(new RestHeaderDefinition("header.1", true), new RestHeaderDefinition("header.2", false))
        );
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        Map<String, List<String>> restHeaders = new HashMap<>();
        restHeaders.put("header.1", Collections.singletonList("boo"));
        restHeaders.put("header.2", List.of("foo", "bar"));
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withHeaders(restHeaders).build();
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWithNamedHandlerEmitsMetricWithName() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        final RestController spyRestController = spy(restController);
        when(spyRestController.getAllHandlers(any(), eq(fakeRequest.rawPath()))).thenReturn(new Iterator<>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public MethodHandlers next() {
                return new MethodHandlers("/").addMethod(GET, RestApiVersion.current(), new RestHandler() {
                    @Override
                    public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                        channel.sendResponse(new RestResponse(RestStatus.OK, "Test"));
                    }

                    @Override
                    public String getName() {
                        return "test_handler_name";
                    }
                });
            }
        });
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.OK);
        spyRestController.dispatchRequest(fakeRequest, channel, threadContext);
        verify(requestsCounter).incrementBy(
            eq(1L),
            eq(Map.of(STATUS_CODE_KEY, 200, HANDLER_NAME_KEY, "test_handler_name", REQUEST_METHOD_KEY, fakeRequest.method().name()))
        );
    }

    public void testCallersOfHandlerThatTracksThemAreCountedByOriginAndClient() {
        registerCallerTrackingHandler("/tracked", RestStatus.OK, true);
        dispatchTo("/tracked", RestStatus.OK, Map.of("X-elastic-product-origin", List.of("kibana"), "User-Agent", List.of("Kibana/9.7.0")));
        dispatchTo("/tracked", RestStatus.OK, Map.of("User-Agent", List.of("Grafana/13.3.2 (linux; amd64)")));
        dispatchTo("/tracked", RestStatus.OK, Map.of("User-Agent", List.of("curl/8.7.1")));

        assertThat(
            usageService.getRestCallerUsageHolder().snapshot(),
            equalTo(
                Map.of(
                    "tracked_handler",
                    Map.of(
                        "rest_origins",
                        Map.of("kibana", Map.of("total", 1L, "failed", 0L), "no_origin", Map.of("total", 2L, "failed", 0L)),
                        "direct_clients",
                        Map.of("grafana", Map.of("total", 1L, "failed", 0L), "curl", Map.of("total", 1L, "failed", 0L))
                    )
                )
            )
        );
    }

    public void testResponsesWithErrorStatusCountAsFailedCallers() {
        registerCallerTrackingHandler("/failing", RestStatus.BAD_REQUEST, true);
        dispatchTo("/failing", RestStatus.BAD_REQUEST, Map.of("User-Agent", List.of("elasticsearch-py/9.5.0")));

        assertThat(
            usageService.getRestCallerUsageHolder().snapshot(),
            equalTo(
                Map.of(
                    "tracked_handler",
                    Map.of(
                        "rest_origins",
                        Map.of("no_origin", Map.of("total", 1L, "failed", 1L)),
                        "direct_clients",
                        Map.of("python", Map.of("total", 1L, "failed", 1L))
                    )
                )
            )
        );
    }

    public void testHandlerThatThrowsCountsAsFailedCaller() {
        restController.registerHandler(new Route(GET, "/throwing"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                throw new IllegalArgumentException("bad request");
            }

            @Override
            public String getName() {
                return "tracked_handler";
            }

            @Override
            public boolean tracksCallers() {
                return true;
            }
        });
        dispatchTo("/throwing", RestStatus.BAD_REQUEST, Map.of("User-Agent", List.of("curl/8.7.1")));

        assertThat(
            usageService.getRestCallerUsageHolder().snapshot(),
            equalTo(
                Map.of(
                    "tracked_handler",
                    Map.of(
                        "rest_origins",
                        Map.of("no_origin", Map.of("total", 1L, "failed", 1L)),
                        "direct_clients",
                        Map.of("curl", Map.of("total", 1L, "failed", 1L))
                    )
                )
            )
        );
    }

    public void testCallersOfHandlerThatDoesNotTrackThemAreNotCounted() {
        registerCallerTrackingHandler("/untracked", RestStatus.OK, false);
        dispatchTo("/untracked", RestStatus.OK, Map.of("User-Agent", List.of("curl/8.7.1")));

        assertThat(usageService.getRestCallerUsageHolder().snapshot().isEmpty(), is(true));
    }

    private void registerCallerTrackingHandler(String path, RestStatus status, boolean tracksCallers) {
        restController.registerHandler(new Route(GET, path), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                channel.sendResponse(new RestResponse(status, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public String getName() {
                return "tracked_handler";
            }

            @Override
            public boolean tracksCallers() {
                return tracksCallers;
            }
        });
    }

    private void dispatchTo(String path, RestStatus expectedStatus, Map<String, List<String>> headers) {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath(path).withHeaders(headers).build();
        AssertingChannel channel = new AssertingChannel(request, true, expectedStatus);
        ThreadContext threadContext = client.threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            restController.dispatchRequest(request, channel, threadContext);
        }
    }

    public void testDispatchWithoutANamedHandlerEmitsMetricWithNoName() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        final RestController spyRestController = spy(restController);
        when(spyRestController.getAllHandlers(any(), eq(fakeRequest.rawPath()))).thenReturn(new Iterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public MethodHandlers next() {
                return null;
            }
        });
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        spyRestController.dispatchRequest(fakeRequest, channel, threadContext);
        verify(requestsCounter).incrementBy(eq(1L), eq(Map.of(STATUS_CODE_KEY, 400)));
    }

    public void testDispatchThrowsEmitsMetric() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        final RestController spyRestController = spy(restController);
        when(spyRestController.getAllHandlers(any(), eq(fakeRequest.rawPath()))).thenReturn(new Iterator<>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public MethodHandlers next() {
                throw new IllegalArgumentException();
            }
        });

        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        spyRestController.dispatchRequest(fakeRequest, channel, threadContext);
        verify(requestsCounter).incrementBy(eq(1L), eq(Map.of(STATUS_CODE_KEY, 400)));
    }

    public void testDispatchNoHandlerEmitsMetric() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        final RestController spyRestController = spy(restController);
        var handlers = List.of(new MethodHandlers("/").addMethod(POST, RestApiVersion.current(), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                channel.sendResponse(new RestResponse(RestStatus.OK, "Test"));
            }

            @Override
            public String getName() {
                return "test_handler_name";
            }
        }));
        when(spyRestController.getAllHandlers(any(), eq(fakeRequest.rawPath()))).thenAnswer(x -> handlers.iterator());

        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.METHOD_NOT_ALLOWED);
        spyRestController.dispatchRequest(fakeRequest, channel, threadContext);
        verify(requestsCounter).incrementBy(eq(1L), eq(Map.of(STATUS_CODE_KEY, 405)));
    }

    public void testDispatchBadRequestEmitsMetric() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();

        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchBadRequest(channel, threadContext, new Exception());
        verify(requestsCounter).incrementBy(eq(1L), eq(Map.of(STATUS_CODE_KEY, 400)));
    }

    /**
     * Check that dispatching a request causes a trace span to be started.
     */
    public void testDispatchStartsTrace() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).build();
        final RestController spyRestController = spy(restController);
        when(spyRestController.getAllHandlers(null, fakeRequest.rawPath())).thenReturn(new Iterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public MethodHandlers next() {
                return new MethodHandlers("/").addMethod(GET, RestApiVersion.current(), (request, channel, client) -> {});
            }
        });
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        verify(instrumentation).start(eq(fakeRequest), isNull());
    }

    public void testRequestWithDisallowedMultiValuedHeaderButSameValues() {
        final ThreadContext threadContext = client.threadPool().getThreadContext();
        Set<RestHeaderDefinition> headers = new HashSet<>(
            Arrays.asList(new RestHeaderDefinition("header.1", true), new RestHeaderDefinition("header.2", false))
        );
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        Map<String, List<String>> restHeaders = new HashMap<>();
        restHeaders.put("header.1", Collections.singletonList("boo"));
        restHeaders.put("header.2", List.of("foo", "foo"));
        RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withHeaders(restHeaders).withPath("/bar").build();
        restController.registerHandler(
            new Route(GET, "/bar"),
            (request, channel, client) -> channel.sendResponse(
                new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
            )
        );
        AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.OK);
        restController.dispatchRequest(fakeRequest, channel, threadContext);
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchExposesHandlerNameToChannel() {
        final AtomicReference<String> observed = new AtomicReference<>();
        restController.registerHandler(new Route(GET, "/handler_name"), new RestHandler() {
            @Override
            public String getName() {
                return "test_handler_action";
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                observed.set(channel.handlerName());
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });
        final RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withPath("/handler_name").build();
        final AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.OK);

        restController.dispatchRequest(fakeRequest, channel, threadContext);

        assertThat(observed.get(), equalTo("test_handler_action"));
    }

    public void testDispatchedFailureRecordsHandlerName() throws Exception {
        final Logger suppressedLogger = LogManager.getLogger("rest.suppressed");
        final MockAppender appender = new MockAppender("rest_controller_suppressed");
        appender.start();
        Loggers.addAppender(suppressedLogger, appender);
        try {
            restController.registerHandler(new Route(GET, "/failing_handler"), new RestHandler() {
                @Override
                public String getName() {
                    return "failing_test_action";
                }

                @Override
                public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws IOException {
                    channel.sendResponse(new RestResponse(channel, new ElasticsearchException("boom")));
                }
            });
            final RestRequest fakeRequest = new FakeRestRequest.Builder(xContentRegistry()).withPath("/failing_handler").build();
            final AssertingChannel channel = new AssertingChannel(fakeRequest, randomBoolean(), RestStatus.INTERNAL_SERVER_ERROR);

            restController.dispatchRequest(fakeRequest, channel, threadContext);

            final MapMessage<?, ?> logged = (MapMessage<?, ?>) appender.getLastEventAndReset().getMessage();
            assertEquals("failing_test_action", logged.getData().get("elasticsearch.rest.handler"));
        } finally {
            Loggers.removeAppender(suppressedLogger, appender);
            appender.stop();
        }
    }

    public void testRegisterAsDeprecatedHandler() {
        RestController controller = mock(RestController.class);

        RestRequest.Method method = randomFrom(methodList);
        String path = "/_" + randomAlphaOfLengthBetween(1, 6);
        RestHandler handler = (request, channel, client) -> {};
        String deprecationMessage = randomAlphaOfLengthBetween(1, 10);

        List<RestApiVersion> replacedInVersions = List.of(RestApiVersion.current(), RestApiVersion.minimumSupported());
        for (RestApiVersion replacedInVersion : replacedInVersions) {
            Level level = replacedInVersion == RestApiVersion.current() ? Level.WARN : DeprecationLogger.CRITICAL;
            clearInvocations(controller);
            Route route = Route.builder(method, path).deprecatedForRemoval(deprecationMessage, replacedInVersion).build();

            // don't want to test everything -- just that it actually wraps the handler
            doCallRealMethod().when(controller).registerHandler(route, handler);
            doCallRealMethod().when(controller)
                .registerAsDeprecatedHandler(method, path, replacedInVersion, handler, deprecationMessage, level);

            controller.registerHandler(route, handler);

            verify(controller).registerHandler(eq(method), eq(path), eq(replacedInVersion), any(DeprecationRestHandler.class));
        }
    }

    public void testRegisterAsReplacedHandler() {
        final RestController controller = mock(RestController.class);

        final RestRequest.Method method = randomFrom(methodList);
        final String path = "/_" + randomAlphaOfLengthBetween(1, 6);
        final RestHandler handler = (request, channel, client) -> {};
        final RestRequest.Method replacedMethod = randomFrom(methodList);
        final String replacedPath = "/_" + randomAlphaOfLengthBetween(1, 6);
        final RestApiVersion current = RestApiVersion.current();
        final RestApiVersion previous = RestApiVersion.previous();
        final String deprecationMessage = "["
            + replacedMethod.name()
            + " "
            + replacedPath
            + "] is deprecated! Use ["
            + method.name()
            + " "
            + path
            + "] instead.";

        List<RestApiVersion> replacedInVersions = List.of(current, previous);
        for (RestApiVersion replacedInVersion : replacedInVersions) {
            clearInvocations(controller);
            Route route = Route.builder(method, path).replaces(replacedMethod, replacedPath, replacedInVersion).build();
            // don't want to test everything -- just that it actually wraps the handler
            doCallRealMethod().when(controller).registerHandler(route, handler);
            Level level = replacedInVersion == current ? Level.WARN : DeprecationLogger.CRITICAL;
            doCallRealMethod().when(controller)
                .registerAsReplacedHandler(
                    method,
                    path,
                    current,
                    handler,
                    replacedMethod,
                    replacedPath,
                    replacedInVersion,
                    deprecationMessage,
                    level
                );

            controller.registerHandler(route, handler);

            // verify we registered the primary handler
            verify(controller).registerHandler(method, path, current, handler);
            // verify we register the replaced handler with the correct deprecation message and level
            verify(controller).registerAsDeprecatedHandler(
                replacedMethod,
                replacedPath,
                replacedInVersion,
                handler,
                deprecationMessage,
                level
            );
        }
    }

    public void testRegisterSecondMethodWithDifferentNamedWildcard() {
        final RestController restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);

        RestRequest.Method firstMethod = randomFrom(methodList);
        RestRequest.Method secondMethod = randomFrom(methodList.stream().filter(m -> m != firstMethod).toList());

        final String path = "/_" + randomAlphaOfLengthBetween(1, 6);

        RestHandler handler = (request, channel, client) -> {};

        restController.registerHandler(new Route(firstMethod, path + "/{wildcard1}"), handler);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> restController.registerHandler(new Route(secondMethod, path + "/{wildcard2}"), handler)
        );

        assertThat(exception.getMessage(), equalTo("Trying to use conflicting wildcard names for same path: wildcard1 and wildcard2"));
    }

    public void testRestInterceptor() throws Exception {
        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        AtomicBoolean wrapperCalled = new AtomicBoolean(false);
        final boolean callHandler = randomBoolean();
        final RestHandler handler = (RestRequest request, RestChannel channel, NodeClient client) -> handlerCalled.set(true);
        final HttpServerTransport httpServerTransport = new TestHttpServerTransport();
        final RestInterceptor interceptor = (request, channel, targetHandler, listener) -> {
            assertSame(handler, targetHandler);
            wrapperCalled.set(true);
            listener.onResponse(callHandler);
        };
        final RestController restController = new RestController(
            interceptor,
            client,
            circuitBreakerService,
            usageService,
            telemetryProvider
        );
        restController.registerHandler(new Route(GET, "/wrapped"), handler);
        RestRequest request = testRestRequest("/wrapped", "{}", XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        httpServerTransport.start();
        assertThat(wrapperCalled.get(), is(true));
        assertThat(handlerCalled.get(), is(callHandler));
    }

    public void testParsedContentIsChargedUntilResponseIsSent() {
        CircuitBreaker requestBreaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        AtomicLong chargedBeforeResponse = new AtomicLong(-1);
        restController.registerHandler(new Route(GET, "/parse"), (request, channel, client) -> {
            try (XContentParser parser = request.contentParser()) {
                parser.map();
            }
            // The parser is closed, but the parsed request stays on the heap until the response is sent, and so does its charge.
            chargedBeforeResponse.set(requestBreaker.getUsed());
            channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });
        // Small enough for the in-flight requests breaker of this test.
        RestRequest request = testRestRequest("/parse", "{\"a\":\"b\"}", XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.OK);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertThat(chargedBeforeResponse.get(), greaterThan(0L));
        assertEquals(0, requestBreaker.getUsed());
    }

    public void testOnlyRequestWithContentOrSourceParamHasParsedContentReservation() {
        List<ParsedContentReservation> reservations = new ArrayList<>();
        List<List<Long>> charges = new ArrayList<>();
        restController.registerHandler(new Route(GET, "/parse"), (request, channel, client) -> {
            ParsedContentReservation reservation = client.threadPool()
                .getThreadContext()
                .getTransient(ParsedContentReservation.TRANSIENT_NAME);
            reservations.add(reservation);
            // What the reservation holds after each of the parsers the request creates has read the content or the source parameter.
            List<Long> charged = new ArrayList<>();
            request.withContentOrSourceParamParserOrNull(parser -> {
                if (parser != null) {
                    parser.map();
                    charged.add(reservation.reservedBytes());
                }
            });
            if (request.hasContentOrSourceParam()) {
                try (XContentParser parser = request.contentOrSourceParamParser()) {
                    parser.map();
                }
                charged.add(reservation.reservedBytes());
            }
            if (request.hasContent()) {
                try (XContentParser parser = request.contentParser()) {
                    parser.map();
                }
                charged.add(reservation.reservedBytes());
                // A copy of the request, such as one that filters its content, charges the same reservation.
                try (XContentParser parser = new FilteredRestRequest(request, Set.of()).contentParser()) {
                    parser.map();
                }
                charged.add(reservation.reservedBytes());
            }
            charges.add(charged);
            channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });
        ThreadContext threadContext = client.threadPool().getThreadContext();
        String content = "{\"a\":\"b\"}";
        for (RestRequest request : List.of(
            new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/parse").build(),
            testRestRequest("/parse", content, XContentType.JSON),
            new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/parse")
                .withParams(new HashMap<>(Map.of("source", content, "source_content_type", "application/json")))
                .build()
        )) {
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                restController.dispatchRequest(request, new AssertingChannel(request, randomBoolean(), RestStatus.OK), threadContext);
            }
        }
        // A request without content has nothing to parse, so it gets no reservation.
        assertNull(reservations.get(0));
        assertThat(charges.get(0), empty());
        // A body or a source parameter is charged by every parser created for it.
        assertNotNull(reservations.get(1));
        assertThat(charges.get(1), hasSize(4));
        assertNotNull(reservations.get(2));
        assertThat(charges.get(2), hasSize(2));
        for (List<Long> charged : charges.subList(1, 3)) {
            assertThat(charged.get(0), greaterThan(0L));
            for (int i = 1; i < charged.size(); i++) {
                assertThat(charged.toString(), charged.get(i), greaterThan(charged.get(i - 1)));
            }
        }
    }

    public void testMultiSearchLinesChargeTheRequest() throws IOException {
        String header = "{\"index\":\"test\"}";
        String body = "{\"size\":1,\"timeout\":\"1s\"}";
        int searches = 2;
        List<Long> charged = new ArrayList<>();
        // The in-flight limit of the shared controller is smaller than the content.
        RestController controller = new RestController(null, client, parsedContentBreakerService(), usageService, telemetryProvider);
        controller.registerHandler(new Route(GET, "/_msearch"), (request, channel, client) -> {
            ParsedContentReservation reservation = client.threadPool()
                .getThreadContext()
                .getTransient(ParsedContentReservation.TRANSIENT_NAME);
            RestMultiSearchAction.parseRequest(request, true, usageService.getSearchUsageHolder(), feature -> true, Optional.empty());
            charged.add(reservation.reservedBytes());
            channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });
        RestRequest request = testRestRequest("/_msearch", (header + "\n" + body + "\n").repeat(searches), XContentType.JSON);
        ThreadContext threadContext = client.threadPool().getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            controller.dispatchRequest(request, new AssertingChannel(request, true, RestStatus.OK), threadContext);
        }
        // The parser of every header and body line charges the request.
        assertThat(charged, equalTo(List.of(searches * (lineCharge(header) + lineCharge(body)))));
    }

    /** What a line of content is charged when it is read on its own. */
    private static long lineCharge(String line) throws IOException {
        try (ParsedContentReservation reservation = new ParsedContentReservation(new NoopCircuitBreaker(CircuitBreaker.REQUEST), true)) {
            try (
                XContentParser parser = reservation.track(
                    XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, line)
                )
            ) {
                while (parser.nextToken() != null) {
                    // Read every token.
                }
            }
            return reservation.reservedBytes();
        }
    }

    public void testParsedContentTripsRequestBreaker() {
        HierarchyCircuitBreakerService breakerService = parsedContentBreakerService();
        CircuitBreaker requestBreaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        RestController controller = new RestController(null, client, breakerService, usageService, telemetryProvider);
        controller.registerHandler(new Route(GET, "/parse"), valuesHandler(true, () -> {}));
        ThreadContext threadContext = client.threadPool().getThreadContext();

        RestRequest small = testRestRequest("/parse", values(100), XContentType.JSON);
        AssertingChannel smallChannel = new AssertingChannel(small, true, RestStatus.OK);
        // As the HTTP layer does, each request is dispatched in a context of its own.
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            controller.dispatchRequest(small, smallChannel, threadContext);
        }
        assertTrue(smallChannel.getSendResponseCalled());
        assertEquals(0, requestBreaker.getTrippedCount());

        // Each value is charged about 140 bytes, so this is about four times the limit, from under 1mb of content.
        RestRequest request = testRestRequest("/parse", values(60_000), XContentType.JSON);
        // The object parser wraps the trip in an XContentParseException, and the response must still be a 429.
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.TOO_MANY_REQUESTS);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            controller.dispatchRequest(request, channel, threadContext);
        }

        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString(ParsedContentReservation.LABEL));
        assertEquals(1, requestBreaker.getTrippedCount());
        assertEquals(0, requestBreaker.getUsed());
    }

    public void testParsedContentOfHandlerThatCannotTripIsChargedWithoutBreaking() {
        HierarchyCircuitBreakerService breakerService = parsedContentBreakerService();
        CircuitBreaker requestBreaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        RestController controller = new RestController(null, client, breakerService, usageService, telemetryProvider);
        AtomicLong usedOnceParsed = new AtomicLong();
        controller.registerHandler(new Route(GET, "/parse"), valuesHandler(false, () -> usedOnceParsed.set(requestBreaker.getUsed())));
        RestRequest request = testRestRequest("/parse", values(60_000), XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);

        controller.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertTrue(channel.getSendResponseCalled());
        // Charged over the limit without a trip, and released with the response.
        assertThat(usedOnceParsed.get(), greaterThan(requestBreaker.getLimit()));
        assertEquals(0, requestBreaker.getTrippedCount());
        assertEquals(0, requestBreaker.getUsed());
    }

    public void testEncodedChunksAreChargedUntilReleased() throws Exception {
        HierarchyCircuitBreakerService breakerService = parsedContentBreakerService();
        CircuitBreaker requestBreaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        RestController controller = new RestController(null, client, breakerService, usageService, telemetryProvider);
        // Each part is a single 3mb item, over the 1 MB charge floor and the breaker's 2mb limit, so it is encoded as one chunk and
        // charged whatever the size hint.
        ChunkedRestResponseBodyPart secondPart = new TextPart(randomAlphaOfLength(3 * 1024 * 1024), null);
        ChunkedRestResponseBodyPart firstPart = new TextPart(randomAlphaOfLength(3 * 1024 * 1024), secondPart);
        controller.registerHandler(
            new Route(GET, "/chunked"),
            (request, channel, client) -> channel.sendResponse(RestResponse.chunked(RestStatus.OK, firstPart, null))
        );
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/chunked").build();
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);
        controller.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertEquals(0, requestBreaker.getUsed());

        List<ReleasableBytesReference> chunks = new ArrayList<>();
        try (RestResponse response = channel.getRestResponse()) {
            ChunkedRestResponseBodyPart body = response.chunkedContent();
            chunks.add(encodeOnNetworkThread(body));
            assertTrue(body.isPartComplete());
            assertFalse(body.isLastPart());
            assertEquals(chunks.getFirst().length(), requestBreaker.getUsed());

            PlainActionFuture<ChunkedRestResponseBodyPart> nextPart = new PlainActionFuture<>();
            body.getNextPart(nextPart);
            ChunkedRestResponseBodyPart next = safeGet(nextPart);
            chunks.add(encodeOnNetworkThread(next));
            assertTrue(next.isPartComplete());
            assertTrue(next.isLastPart());

            // Both chunks are charged, over the limit without a trip, and each is released with its chunk.
            assertEquals(chunks.get(0).length() + chunks.get(1).length(), requestBreaker.getUsed());
            assertThat(requestBreaker.getUsed(), greaterThan(requestBreaker.getLimit()));
            assertEquals(0, requestBreaker.getTrippedCount());
            chunks.removeFirst().close();
            assertEquals(chunks.getFirst().length(), requestBreaker.getUsed());
        } finally {
            Releasables.close(chunks);
        }
        assertEquals(0, requestBreaker.getUsed());
    }

    public void testChunkIsNotChargedIfBodyFailsAfterEncoding() throws Exception {
        HierarchyCircuitBreakerService breakerService = parsedContentBreakerService();
        CircuitBreaker requestBreaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        RestController controller = new RestController(null, client, breakerService, usageService, telemetryProvider);
        String item = randomAlphaOfLength(between(RestController.MIN_CHARGED_BYTES, 2 * RestController.MIN_CHARGED_BYTES));
        // Fails once its chunk is encoded, when the response stats ask whether it was the last part.
        ChunkedRestResponseBodyPart failing = new TextPart(item, null) {
            @Override
            public boolean isLastPart() {
                if (isPartComplete()) {
                    throw new IllegalStateException("simulated failure after encoding");
                }
                return super.isLastPart();
            }
        };
        controller.registerHandler(
            new Route(GET, "/chunked"),
            (request, channel, client) -> channel.sendResponse(RestResponse.chunked(RestStatus.OK, failing, null))
        );
        RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/chunked").build();
        AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);
        controller.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());

        RestResponse response = channel.getRestResponse();
        try {
            ExecutionException e = expectThrows(ExecutionException.class, () -> encodeOnNetworkThread(response.chunkedContent()));
            assertThat(e.getCause(), instanceOf(IllegalStateException.class));
            // The chunk never reaches the HTTP layer, so nothing would release a charge for it.
            assertEquals(0, requestBreaker.getUsed());
        } finally {
            // Closed on a network thread, as the HTTP layer does, since the response stats check that once a chunk is recorded.
            onNetworkThread(() -> {
                response.close();
                return null;
            });
        }
    }

    public void testOnlyChunksOfAtLeastTheMinimumAreCharged() throws Exception {
        HierarchyCircuitBreakerService breakerService = parsedContentBreakerService();
        CircuitBreaker requestBreaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
        RestController controller = new RestController(null, client, breakerService, usageService, telemetryProvider);
        AtomicInteger itemBytes = new AtomicInteger();
        controller.registerHandler(
            new Route(GET, "/chunked"),
            (request, channel, client) -> channel.sendResponse(
                RestResponse.chunked(RestStatus.OK, new TextPart(randomAlphaOfLength(itemBytes.get()), null), null)
            )
        );
        for (int bytes : new int[] { RestController.MIN_CHARGED_BYTES - 1, RestController.MIN_CHARGED_BYTES }) {
            itemBytes.set(bytes);
            RestRequest request = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withPath("/chunked").build();
            AssertingChannel channel = new AssertingChannel(request, true, RestStatus.OK);
            // As the HTTP layer does, each request is dispatched in a context of its own.
            try (ThreadContext.StoredContext ignored = client.threadPool().getThreadContext().stashContext()) {
                controller.dispatchRequest(request, channel, client.threadPool().getThreadContext());
            }
            try (
                RestResponse response = channel.getRestResponse();
                ReleasableBytesReference chunk = encodeOnNetworkThread(response.chunkedContent())
            ) {
                assertEquals(bytes, chunk.length());
                assertEquals(bytes < RestController.MIN_CHARGED_BYTES ? 0 : bytes, requestBreaker.getUsed());
            }
            assertEquals(0, requestBreaker.getUsed());
        }
    }

    /** A body part with the single text item {@code item}, followed by {@code next} if it is not {@code null}. */
    private static class TextPart implements ChunkedRestResponseBodyPart {

        private final ChunkedRestResponseBodyPart text;
        @Nullable
        private final ChunkedRestResponseBodyPart next;

        TextPart(String item, @Nullable ChunkedRestResponseBodyPart next) {
            this.text = ChunkedRestResponseBodyPart.fromTextChunks(
                RestResponse.TEXT_CONTENT_TYPE,
                Iterators.single(writer -> writer.write(item))
            );
            this.next = next;
        }

        @Override
        public boolean isPartComplete() {
            return text.isPartComplete();
        }

        @Override
        public boolean isLastPart() {
            return next == null;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            listener.onResponse(next);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            return text.encodeChunk(sizeHint, recycler);
        }

        @Override
        public String getResponseContentTypeString() {
            return text.getResponseContentTypeString();
        }
    }

    /** Encodes the next chunk of {@code body} on a network thread, as the HTTP layer does. */
    private static ReleasableBytesReference encodeOnNetworkThread(ChunkedRestResponseBodyPart body) throws Exception {
        return onNetworkThread(() -> body.encodeChunk(randomIntBetween(1, 1024), BytesRefRecycler.NON_RECYCLING_INSTANCE));
    }

    /** Runs {@code task} on a thread named as a network thread, for the code that asserts it runs on one. */
    private static <T> T onNetworkThread(Callable<T> task) throws Exception {
        FutureTask<T> future = new FutureTask<>(task);
        new Thread(future, Transports.TEST_MOCK_TRANSPORT_THREAD_PREFIX + "[test]").start();
        return future.get(10, TimeUnit.SECONDS);
    }

    /** A request breaker limit of 2mb, checked against charges only, so that the results do not depend on the test JVM's heap. */
    private static HierarchyCircuitBreakerService parsedContentBreakerService() {
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.builder()
                .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "2mb")
                .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
                .build(),
            List.of(),
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
    }

    /** A handler that parses the {@code values} of the content with an object parser and runs {@code onceParsed} before it responds. */
    private static RestHandler valuesHandler(boolean canTripCircuitBreaker, Runnable onceParsed) {
        ObjectParser<List<String>, Void> objectParser = new ObjectParser<>("test", ArrayList::new);
        objectParser.declareStringArray(List::addAll, new ParseField("values"));
        return new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                try (XContentParser parser = request.contentParser()) {
                    objectParser.parse(parser, null);
                }
                onceParsed.run();
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean canTripCircuitBreaker() {
                return canTripCircuitBreaker;
            }
        };
    }

    /** {@code {"values": [...]}} with {@code count} values. */
    private static String values(int count) {
        StringBuilder content = new StringBuilder("{\"values\":[");
        for (int i = 0; i < count; i++) {
            content.append(i == 0 ? "" : ",").append("\"value-").append(i).append('"');
        }
        return content.append("]}").toString();
    }

    public void testDispatchRequestAddsAndFreesBytesOnSuccess() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.OK);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequestAddsAndFreesBytesOnError() {
        int contentLength = BREAKER_LIMIT.bytesAsInt();
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/error", content, XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.BAD_REQUEST);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequestAddsAndFreesBytesOnlyOnceOnError() {
        try {
            RestController.PERMIT_DOUBLE_RESPONSE = true;
            int contentLength = BREAKER_LIMIT.bytesAsInt();
            String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
            // we will produce an error in the rest handler and one more when sending the error response
            RestRequest request = testRestRequest("/error", content, XContentType.JSON);
            ExceptionThrowingChannel channel = new ExceptionThrowingChannel(request, randomBoolean());

            restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

            assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
            assertEquals(0, inFlightRequestsBreaker.getUsed());
        } finally {
            RestController.PERMIT_DOUBLE_RESPONSE = false;
        }
    }

    public void testDispatchRequestAddsAndFreesBytesOnlyOnceOnErrorDuringSend() {
        try {
            RestController.PERMIT_DOUBLE_RESPONSE = true;
            int contentLength = Math.toIntExact(BREAKER_LIMIT.getBytes());
            String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
            // use a real recycler that tracks leaks and create some content bytes in the test handler to check for leaks
            final BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
            restController.registerHandler(
                new Route(GET, "/foo"),
                (request, c, client) -> new RestToXContentListener<>(c).onResponse((b, p) -> b.startObject().endObject())
            );
            // we will produce an error in the rest handler and one more when sending the error response
            RestRequest request = testRestRequest("/foo", content, XContentType.JSON);
            ExceptionThrowingChannel channel = new ExceptionThrowingChannel(request, randomBoolean()) {
                @Override
                protected BytesStream newBytesOutput() {
                    return new RecyclerBytesStreamOutput(recycler);
                }
            };

            restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

            assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
            assertEquals(0, inFlightRequestsBreaker.getUsed());
        } finally {
            RestController.PERMIT_DOUBLE_RESPONSE = false;
        }
    }

    public void testDispatchRequestLimitsBytes() {
        int contentLength = BREAKER_LIMIT.bytesAsInt() + 1;
        String content = randomAlphaOfLength((int) Math.round(contentLength / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, XContentType.JSON);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.TOO_MANY_REQUESTS);

        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());

        assertEquals(1, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequestOfHandlerThatCannotTripLimitsBytesBeyondAllowance() {
        restController.registerHandler(new Route(GET, "/cannot-trip"), valuesHandler(false, () -> {}));
        ThreadContext threadContext = client.threadPool().getThreadContext();

        // Over the in-flight limit, and within the allowance.
        String small = values(between(10, 100));
        assertThat((long) small.length(), greaterThan(BREAKER_LIMIT.getBytes()));
        RestRequest smallRequest = testRestRequest("/cannot-trip", small, XContentType.JSON);
        AssertingChannel smallChannel = new AssertingChannel(smallRequest, true, RestStatus.OK);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            restController.dispatchRequest(smallRequest, smallChannel, threadContext);
        }
        assertTrue(smallChannel.getSendResponseCalled());
        assertEquals(0, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());

        // Rejected before it is parsed, so it need not be valid content.
        String large = "x".repeat(Math.toIntExact(ParsedContentReservation.NON_TRIPPING_ALLOWANCE_BYTES + 1));
        RestRequest largeRequest = testRestRequest("/cannot-trip", large, XContentType.JSON);
        AssertingChannel largeChannel = new AssertingChannel(largeRequest, true, RestStatus.TOO_MANY_REQUESTS);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            restController.dispatchRequest(largeRequest, largeChannel, threadContext);
        }
        assertTrue(largeChannel.getSendResponseCalled());
        assertEquals(1, inFlightRequestsBreaker.getTrippedCount());
        assertEquals(0, inFlightRequestsBreaker.getUsed());
    }

    public void testDispatchRequiresContentTypeForRequestsWithContent() {
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        RestRequest request = testRestRequest("/", content, null);
        AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController = new RestController(null, null, circuitBreakerService, usageService, telemetryProvider);
        restController.registerHandler(
            new Route(GET, "/"),
            (r, c, client) -> c.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY))
        );

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchDoesNotRequireContentTypeForRequestsWithoutContent() {
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchFailsWithPlainText() {
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray(content), null)
            .withPath("/foo")
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("text/plain")))
            .build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(
            new Route(GET, "/foo"),
            (request, channel1, client) -> channel1.sendResponse(
                new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
            )
        );

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchUnsupportedContentType() {
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray("{}"), null)
            .withPath("/")
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("application/x-www-form-urlencoded")))
            .build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWorksWithNewlineDelimitedJson() {
        final String mediaType = "application/x-ndjson";
        String content = randomAlphaOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray(content), null)
            .withPath("/foo")
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList(mediaType)))
            .build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                assertThat(request.contentParser().getRestApiVersion(), is(RestApiVersion.current()));

                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return RestHandler.super.mediaTypesValid(request) && XContentType.supportsDelimitedBulkRequests(request.getXContentType());
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWithContentStream() {
        final String mediaType = randomFrom("application/json", "application/smile");
        final List<String> contentTypeHeader = Collections.singletonList(mediaType);
        XContentType contentType = RestRequest.parseContentType(contentTypeHeader);
        byte[] content = randomByteArrayOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        if (contentType == XContentType.SMILE) {
            // fake smile bytes to make parser happy
            content[0] = (byte) ':';
            content[1] = (byte) ')';
            content[2] = (byte) '\n';
            content[3] = 0;
        }
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray(content),
            contentType
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", contentTypeHeader)).build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                assertThat(request.contentParser().getRestApiVersion(), is(RestApiVersion.current()));

                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return RestHandler.super.mediaTypesValid(request) && XContentType.supportsDelimitedBulkRequests(request.getXContentType());
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchWithContentStreamNoContentType() {
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray("{}"), null)
            .withPath("/foo")
            .build();
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return RestHandler.super.mediaTypesValid(request) && XContentType.supportsDelimitedBulkRequests(request.getXContentType());
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testNonStreamingXContentCausesErrorResponse() throws IOException {
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            BytesReference.bytes(YamlXContent.contentBuilder().startObject().endObject()),
            XContentType.YAML
        ).withPath("/foo").build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return RestHandler.super.mediaTypesValid(request) && XContentType.supportsDelimitedBulkRequests(request.getXContentType());
            }
        });
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testUnknownContentWithContentStream() {
        RestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(
            new BytesArray("aaaabbbbb"),
            null
        ).withPath("/foo").withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList("foo/bar"))).build();
        if (randomBoolean()) {
            fakeRestRequest = new RestRequest(fakeRestRequest);
        }
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return RestHandler.super.mediaTypesValid(request) && XContentType.supportsDelimitedBulkRequests(request.getXContentType());
            }
        });
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchBadRequest() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchBadRequest(
            channel,
            client.threadPool().getThreadContext(),
            randomBoolean() ? new IllegalStateException("bad request") : new Throwable("bad request")
        );
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("bad request"));
    }

    public void testDoesNotConsumeContent() throws Exception {
        final RestRequest.Method method = randomFrom(methodList);
        restController.registerHandler(new Route(method, "/notconsumed"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }

            @Override
            public boolean canTripCircuitBreaker() {
                return false;
            }
        });

        final XContentBuilder content = XContentBuilder.builder(randomFrom(XContentType.values()).xContent())
            .startObject()
            .field("field", "value")
            .endObject();
        final FakeRestRequest restRequest = new FakeRestRequest.Builder(xContentRegistry()).withPath("/notconsumed")
            .withMethod(method)
            .withContent(BytesReference.bytes(content), content.contentType())
            .build();

        final AssertingChannel channel = new AssertingChannel(restRequest, randomBoolean(), RestStatus.OK);
        assertFalse(channel.getSendResponseCalled());
        assertFalse(restRequest.isContentConsumed());

        restController.dispatchRequest(restRequest, channel, client.threadPool().getThreadContext());

        assertTrue(channel.getSendResponseCalled());
        assertFalse("RestController must not consume request content", restRequest.isContentConsumed());
    }

    public void testDispatchBadRequestUnknownCause() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchBadRequest(channel, client.threadPool().getThreadContext(), null);
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("unknown cause"));
    }

    public void testDispatchBadRequestWithValidationException() {
        final RestStatus status = randomFrom(RestStatus.values());
        final Exception exception = new ElasticsearchStatusException("bad bad exception", status);
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).build();

        // it's always a 400 bad request when dispatching "regular" {@code ElasticsearchException}
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.BAD_REQUEST);
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchBadRequest(channel, client.threadPool().getThreadContext(), exception);
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("bad bad exception"));

        // but {@code HttpHeadersValidationException} do carry over the rest response code
        channel = new AssertingChannel(fakeRestRequest, randomBoolean(), status);
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchBadRequest(channel, client.threadPool().getThreadContext(), new HttpHeadersValidationException(exception));
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().content().utf8ToString(), containsString("bad bad exception"));
    }

    public void testFavicon() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(GET)
            .withPath("/favicon.ico")
            .build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().contentType(), containsString("image/x-icon"));
    }

    public void testFaviconWithWrongHttpMethod() {
        final FakeRestRequest fakeRestRequest = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withMethod(
            randomValueOtherThanMany(m -> m == GET || m == OPTIONS, () -> randomFrom(RestRequest.Method.values()))
        ).withPath("/favicon.ico").build();
        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.METHOD_NOT_ALLOWED);
        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().getHeaders().containsKey("Allow"), equalTo(true));
        assertThat(channel.getRestResponse().getHeaders().get("Allow"), hasItem(equalTo(GET.toString())));
    }

    public void testDispatchUnsupportedHttpMethod() {
        final boolean hasContent = randomBoolean();
        final RestRequest request = RestRequest.request(parserConfig(), new HttpRequest() {
            @Override
            public RestRequest.Method method() {
                throw new IllegalArgumentException("test");
            }

            @Override
            public String uri() {
                return "/";
            }

            @Override
            public String getScheme() {
                return "http";
            }

            @Override
            public HttpBody body() {
                if (hasContent) {
                    return HttpBody.fromBytesReference(new BytesArray("test"));
                }
                return HttpBody.empty();
            }

            @Override
            public void setBody(HttpBody body) {
                throw new IllegalStateException("not allowed");
            }

            @Override
            public Map<String, List<String>> getHeaders() {
                Map<String, List<String>> headers = new HashMap<>();
                if (hasContent) {
                    headers.put("Content-Type", Collections.singletonList("text/plain"));
                }
                return headers;
            }

            @Override
            public List<String> strictCookies() {
                return null;
            }

            @Override
            public HttpVersion protocolVersion() {
                return randomFrom(HttpVersion.values());
            }

            @Override
            public HttpRequest removeHeader(String header) {
                return this;
            }

            @Override
            public boolean hasContent() {
                return hasContent;
            }

            @Override
            public HttpResponse createResponse(RestStatus status, BytesReference content) {
                return null;
            }

            @Override
            public HttpResponse createResponse(RestStatus status, ChunkedRestResponseBodyPart firstBodyPart) {
                throw new AssertionError("should not be called");
            }

            @Override
            public void release() {}

            @Override
            public Exception getInboundException() {
                return null;
            }
        }, null);

        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.METHOD_NOT_ALLOWED);
        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(channel.getRestResponse().getHeaders().containsKey("Allow"), equalTo(true));
        assertThat(channel.getRestResponse().getHeaders().get("Allow"), hasItem(equalTo(GET.toString())));
    }

    /**
     * Check that when dispatching a request, if an IllegalArgumentException is thrown, then a trace span is started
     * and the exception is captured in the span.
     */
    public void testDispatchUnsupportedHttpMethodTracesException() {
        final RestRequest request = new FakeRestRequest() {
            @Override
            public Method method() {
                throw new IllegalArgumentException("test");
            }
        };

        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.METHOD_NOT_ALLOWED);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        verify(instrumentation).start(any(RestRequest.class), isNull());
        verify(instrumentation).recordException(any(RestRequest.class), any(IllegalArgumentException.class));
    }

    public void testDispatchCompatibleHandler() {

        RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);

        final RestApiVersion version = RestApiVersion.minimumSupported();

        final String mediaType = randomCompatibleMediaType(version);
        FakeRestRequest fakeRestRequest = requestWithContent(mediaType);
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);

        // dispatch to a compatible handler
        restController.registerHandler(GET, "/foo", RestApiVersion.minimumSupported(), (request, channel1, client) -> {
            // in real use case we will use exact version RestApiVersion.V_7
            XContentBuilder xContentBuilder = channel1.newBuilder();
            assertThat(xContentBuilder.getRestApiVersion(), equalTo(RestApiVersion.minimumSupported()));
            assertThat(request.contentParser().getRestApiVersion(), equalTo(RestApiVersion.minimumSupported()));
            channel1.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, new ThreadContext(Settings.EMPTY));
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchCompatibleRequestToNewlyAddedHandler() {

        RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);

        final RestApiVersion version = RestApiVersion.minimumSupported();

        final String mediaType = randomCompatibleMediaType(version);
        FakeRestRequest fakeRestRequest = requestWithContent(mediaType);
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);

        // dispatch to a CURRENT newly added handler
        restController.registerHandler(new Route(GET, "/foo"), (request, channel1, client) -> {
            XContentBuilder xContentBuilder = channel1.newBuilder();
            // even though the handler is CURRENT, the xContentBuilder has the version requested by a client.
            // This allows to implement the compatible logic within the serialisation without introducing V7 (compatible) handler
            // when only response shape has changed
            assertThat(xContentBuilder.getRestApiVersion(), equalTo(RestApiVersion.minimumSupported()));
            assertThat(request.contentParser().getRestApiVersion(), equalTo(RestApiVersion.minimumSupported()));

            channel1.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, new ThreadContext(Settings.EMPTY));
        assertTrue(channel.getSendResponseCalled());
    }

    private FakeRestRequest requestWithContent(String mediaType) {
        byte[] content = randomByteArrayOfLength((int) Math.round(BREAKER_LIMIT.getBytes() / inFlightRequestsBreaker.getOverhead()));
        final List<String> mediaTypeList = Collections.singletonList(mediaType);
        XContentType contentType = RestRequest.parseContentType(mediaTypeList);
        if (contentType == XContentType.SMILE || contentType == XContentType.VND_SMILE) {
            // fake smile bytes to make parser happy
            content[0] = (byte) ':';
            content[1] = (byte) ')';
            content[2] = (byte) '\n';
            content[3] = 0;
        }
        return new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY).withContent(new BytesArray(content), contentType)
            .withPath("/foo")
            .withHeaders(Map.of("Content-Type", mediaTypeList, "Accept", mediaTypeList))
            .build();
    }

    public void testCurrentVersionVNDMediaTypeIsNotUsingCompatibility() {
        RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);

        final RestApiVersion version = RestApiVersion.current();

        final String mediaType = randomCompatibleMediaType(version);
        FakeRestRequest fakeRestRequest = requestWithContent(mediaType);
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);

        // dispatch to a CURRENT newly added handler
        restController.registerHandler(new Route(GET, "/foo"), (request, channel1, client) -> {
            // the media type is in application/vnd.elasticsearch form but with compatible-with=CURRENT.
            // Hence compatibility is not used.

            XContentBuilder xContentBuilder = channel1.newBuilder();
            assertThat(request.contentParser().getRestApiVersion(), equalTo(RestApiVersion.current()));
            assertThat(xContentBuilder.getRestApiVersion(), equalTo(RestApiVersion.current()));
            channel1.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, new ThreadContext(Settings.EMPTY));
        assertTrue(channel.getSendResponseCalled());
    }

    public void testCustomMediaTypeValidation() {
        RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);

        final String mediaType = "application/x-protobuf";
        FakeRestRequest fakeRestRequest = requestWithContent(mediaType);
        AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.OK);

        // register handler that handles custom media type validation
        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return request.getXContentType() == null
                    && request.getParsedContentType().mediaTypeWithoutParameters().equals("application/x-protobuf");
            }

            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
                channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            }
        });

        assertFalse(channel.getSendResponseCalled());
        restController.dispatchRequest(fakeRestRequest, channel, new ThreadContext(Settings.EMPTY));
        assertTrue(channel.getSendResponseCalled());
    }

    public void testBrowserSafelistedContentTypesAreRejected() {
        RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);

        final String mediaType = randomFrom(RestController.SAFELISTED_MEDIA_TYPES);
        FakeRestRequest fakeRestRequest = requestWithContent(mediaType);

        final AssertingChannel channel = new AssertingChannel(fakeRestRequest, randomBoolean(), RestStatus.NOT_ACCEPTABLE);

        restController.registerHandler(new Route(GET, "/foo"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {}
        });

        restController.dispatchRequest(fakeRestRequest, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
        assertThat(
            channel.getRestResponse().content().utf8ToString(),
            containsString("Content-Type header [" + mediaType + "] is not supported")
        );
    }

    public void testFormEncodedBodySupportRequiresMatchingGetRoute() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        final RestHandler handler = new FormEncodedHandler(List.of(new Route(POST, "/form-only")));

        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> restController.registerHandler(handler));
        assertThat(
            e.getMessage(),
            equalTo(
                "handler [org.elasticsearch.rest.RestControllerTests$FormEncodedHandler] supports read-only form-encoded POST bodies "
                    + "but route [POST /form-only] does not have a matching GET route"
            )
        );
    }

    public void testFormEncodedBodySupportRequiresMatchingGetRouteForReplacedRoutes() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        final RestHandler handler = new FormEncodedHandler(
            List.of(
                new Route(GET, "/form"),
                Route.builder(POST, "/form").replaces(POST, "/old-form", RestApiVersion.minimumSupported()).build()
            )
        );

        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> restController.registerHandler(handler));
        assertThat(
            e.getMessage(),
            equalTo(
                "handler [org.elasticsearch.rest.RestControllerTests$FormEncodedHandler] supports read-only form-encoded POST bodies "
                    + "but route [POST /old-form] does not have a matching GET route"
            )
        );
    }

    public void testFormEncodedBodySupportRejectsNonGetPostRoutes() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        final RestHandler handler = new FormEncodedHandler(
            List.of(new Route(GET, "/form"), new Route(POST, "/form"), new Route(DELETE, "/form"))
        );

        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> restController.registerHandler(handler));
        assertThat(
            e.getMessage(),
            equalTo(
                "handler [org.elasticsearch.rest.RestControllerTests$FormEncodedHandler] supports read-only form-encoded POST bodies "
                    + "but route [DELETE /form] is not a GET or POST route"
            )
        );
    }

    public void testDispatchAllowsFormEncodedBodyWhenInterceptorAllowsSafelistedContentType() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        final RestHandler handler = new FormEncodedHandler(List.of(new Route(GET, "/form"), new Route(POST, "/form")), request -> {
            assertThat(request.param("query"), equalTo("from_body"));
            assertThat(request.repeatedParamAsList("match[]"), equalTo(List.of("from_body_one", "from_body_two")));
        });
        restController.registerHandler(handler);

        final RestRequest request = formPostRequest(
            "/form",
            "query=from_body&match%5B%5D=from_body_one&match%5B%5D=from_body_two",
            RestController.FORM_URLENCODED_MEDIA_TYPE
        );

        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.OK);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchRejectsFormEncodedBodyWhenInterceptorRejectsSafelistedContentType() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        restController.registerHandler(
            new FormEncodedHandler(
                List.of(new Route(GET, "/form"), new Route(POST, "/form")),
                request -> fail("handler should not be called")
            )
        );

        final RestRequest request = formPostRequest("/form", "query=from_body", RestController.FORM_URLENCODED_MEDIA_TYPE);
        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchRejectsFormEncodedBodyForNonOptedInHandlerEvenWhenInterceptorAllowsSafelistedContentType() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(new Route(POST, "/form"), (request, channel, client) -> fail("handler should not be called"));

        final RestRequest request = formPostRequest("/form", "query=from_body", RestController.FORM_URLENCODED_MEDIA_TYPE);
        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchRejectsFormEncodedBodyForNonPostMethodsEvenWhenInterceptorAllowsSafelistedContentType() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(new Route(DELETE, "/form"), (request, channel, client) -> fail("handler should not be called"));

        final RestRequest request = formRequest(DELETE, "/form", "query=from_body", RestController.FORM_URLENCODED_MEDIA_TYPE);
        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchRejectsOtherSafelistedBodyTypesWhenHandlerDoesNotAcceptThem() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(
            new FormEncodedHandler(
                List.of(new Route(GET, "/form"), new Route(POST, "/form")),
                request -> fail("handler should not receive non-form safelisted content")
            )
        );

        for (String mediaType : List.of("multipart/form-data", "text/plain")) {
            final RestRequest request = formPostRequest("/form", "query=from_body", mediaType);
            final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
            restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
            assertTrue(channel.getSendResponseCalled());
        }
    }

    public void testDispatchRejectsSafelistedBodyTypesEvenWhenHandlerAcceptsThem() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(new Route(POST, "/plain"), new RestHandler() {
            @Override
            public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
                fail("handler should not receive safelisted content without the form-encoded POST opt-in");
            }

            @Override
            public boolean mediaTypesValid(RestRequest request) {
                return request.getParsedContentType() != null
                    && request.getParsedContentType().mediaTypeWithoutParameters().equals("text/plain");
            }
        });

        final RestRequest request = formRequest(POST, "/plain", "plain text", "text/plain");
        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.NOT_ACCEPTABLE);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDispatchRejectsDuplicateFormEncodedBodyParameters() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(
            new FormEncodedHandler(
                List.of(new Route(GET, "/form"), new Route(POST, "/form")),
                request -> fail("duplicate form-encoded parameter should be rejected before the handler is called")
            )
        );

        final RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath("/form")
            .withMethod(POST)
            .withMultiParams(RequestParams.fromQueryString("query=from_uri"))
            .withContent(new BytesArray("query=from_body"), null)
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList(RestController.FORM_URLENCODED_MEDIA_TYPE)))
            .build();

        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    public void testDirectRegistrationRejectsReadOnlyFormEncodedBodySupportWithoutDeclaredPostRoute() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        final RestHandler handler = new DirectlyRegisteredFormEncodedHandler();

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> restController.registerHandler(POST, "/form", RestApiVersion.current(), handler)
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "handler [org.elasticsearch.rest.RestControllerTests$DirectlyRegisteredFormEncodedHandler] supports read-only "
                    + "form-encoded POST bodies but does not define any POST routes"
            )
        );
    }

    public void testDirectRegistrationRejectsUndeclaredReadOnlyFormEncodedRoute() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        final RestHandler handler = new FormEncodedHandler(List.of(new Route(GET, "/declared"), new Route(POST, "/declared")));

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> restController.registerHandler(POST, "/undeclared", RestApiVersion.current(), handler)
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "handler [org.elasticsearch.rest.RestControllerTests$FormEncodedHandler] supports read-only form-encoded POST bodies "
                    + "but registered route [POST /undeclared] is not declared by the handler"
            )
        );
    }

    public void testDispatchRejectsMalformedFormEncodedBody() {
        final RestController restController = restControllerAllowingSafelistedContentTypes();
        restController.registerHandler(new FormEncodedHandler(List.of(new Route(GET, "/form"), new Route(POST, "/form"))));

        final RestRequest request = formPostRequest("/form", "query=%", RestController.FORM_URLENCODED_MEDIA_TYPE);

        final AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.BAD_REQUEST);
        restController.dispatchRequest(request, channel, client.threadPool().getThreadContext());
        assertTrue(channel.getSendResponseCalled());
    }

    /**
     * A handler with fixed declared parameters, used to check which parameters the capabilities check reports as supported.
     * A {@code null} set means the handler does not declare its parameters.
     */
    private static class DeclaredParametersHandler extends BaseRestHandler {
        private final String path;
        private final Set<String> queryParameters;
        private final Set<String> allParameters;

        DeclaredParametersHandler(String path, Set<String> queryParameters, Set<String> allParameters) {
            this.path = path;
            this.queryParameters = queryParameters;
            this.allParameters = allParameters;
        }

        @Override
        public String getName() {
            return "declared_parameters_handler";
        }

        @Override
        public List<Route> routes() {
            return List.of(new Route(GET, path));
        }

        @Override
        public Set<String> supportedQueryParameters() {
            return queryParameters;
        }

        @Override
        public Set<String> allSupportedParameters() {
            return allParameters;
        }

        @Override
        protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
            return channel -> {};
        }
    }

    private boolean checkSupported(String path, Set<String> parameters) {
        return restController.checkSupported(GET, path, parameters, Set.of(), RestApiVersion.current());
    }

    public void testCheckSupportedAcceptsParameters() {
        restController.registerHandler(
            new DeclaredParametersHandler(
                "/declared/{path_param}",
                Set.of("query_param"),
                Set.of("query_param", "path_param", "response_param")
            )
        );

        assertTrue(checkSupported("/declared/x", Set.of()));
        assertTrue(checkSupported("/declared/x", Set.of("query_param")));
        // the handler accepts these in a request, even though they are not query parameters
        assertTrue(checkSupported("/declared/x", Set.of("path_param", "response_param")));
        // every handler that declares its parameters accepts these
        for (String common : List.of("format", "filter_path", "pretty", "human", "error_trace")) {
            assertTrue(common, checkSupported("/declared/x", Set.of(common)));
        }
        assertTrue(checkSupported("/declared/x", Set.of("query_param", "pretty", "error_trace")));
    }

    public void testCheckSupportedRejectsUnknownParameters() {
        restController.registerHandler(
            new DeclaredParametersHandler("/declared/{path_param}", Set.of("query_param"), Set.of("query_param", "path_param"))
        );

        assertFalse(checkSupported("/declared/x", Set.of("unknown")));
        assertFalse(checkSupported("/declared/x", Set.of("query_param", "pretty", "unknown")));
        // end users cannot set the internal markers, so they are not reported as supported
        for (String internal : RestRequest.INTERNAL_MARKER_REQUEST_PARAMETERS) {
            assertFalse(internal, checkSupported("/declared/x", Set.of(internal)));
        }
    }

    public void testCheckSupportedWithoutDeclaredParameters() {
        // if query parameters set is null, it just reports everything as supported
        // TODO: remove this test when the default implementation of supportedQueryParameters is updated
        restController.registerHandler(new DeclaredParametersHandler("/undeclared", null, null));

        assertThat(checkSupported("/undeclared", Set.of(randomAlphaOfLength(8), "pretty")), is(true));
    }

    public void testRegisterWithReservedPath() {
        final RestController restController = new RestController(null, client, circuitBreakerService, usageService, telemetryProvider);
        for (String path : RestController.RESERVED_PATHS) {
            IllegalArgumentException iae = expectThrows(IllegalArgumentException.class, () -> {
                restController.registerHandler(
                    new Route(randomFrom(methodList), path),
                    (request, channel, client) -> channel.sendResponse(
                        new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY)
                    )
                );
            });
            assertThat(iae.getMessage(), containsString("path [" + path + "] is a reserved path and may not be registered"));
        }
    }

    /*
     * Test that when serverless is disabled, all endpoints are available regardless of ServerlessScope annotations.
     */
    public void testApiProtectionWithServerlessDisabled() {
        final RestController restController = new RestController(
            null,
            client,
            circuitBreakerService,
            new UsageService(),
            telemetryProvider
        );
        restController.registerHandler(new PublicRestHandler());
        restController.registerHandler(new InternalRestHandler());
        restController.registerHandler(new HiddenRestHandler());
        List<String> accessiblePaths = List.of("/public", "/internal", "/hidden");
        accessiblePaths.forEach(path -> {
            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath(path).build();
            AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.OK);
            restController.dispatchRequest(request, channel, new ThreadContext(Settings.EMPTY));
        });
    }

    /*
     * Test that when serverless is enabled, a normal user can not access endpoints without a ServerlessScope annotation.
     */
    public void testApiProtectionWithServerlessEnabledAsEndUser() {
        final RestController restController = new RestController(
            null,
            client,
            circuitBreakerService,
            new UsageService(),
            telemetryProvider
        );
        restController.registerHandler(new PublicRestHandler());
        restController.registerHandler(new InternalRestHandler());
        restController.registerHandler(new HiddenRestHandler());

        final Consumer<List<String>> checkUnprotected = paths -> paths.forEach(path -> {
            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath(path).build();
            AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.OK);
            restController.dispatchRequest(request, channel, new ThreadContext(Settings.EMPTY));
        });
        final Consumer<List<String>> checkProtected = paths -> paths.forEach(path -> {
            RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withPath(path).build();
            AssertingChannel channel = new AssertingChannel(request, randomBoolean(), RestStatus.GONE);
            restController.dispatchRequest(request, channel, new ThreadContext(Settings.EMPTY));

            RestResponse restResponse = channel.getRestResponse();
            Map<String, Object> map = XContentHelper.convertToMap(restResponse.content(), false, XContentType.JSON).v2();
            assertEquals(410, map.get("status"));
            @SuppressWarnings("unchecked")
            Map<String, Object> error = (Map<String, Object>) map.get("error");
            assertEquals("api_not_available_exception", error.get("type"));
            assertTrue(error.get("reason").toString().contains("not available when running in serverless mode"));

        });

        List<String> accessiblePaths = List.of("/public", "/internal");
        List<String> inaccessiblePaths = List.of("/hidden");

        // API protections are disabled by default
        checkUnprotected.accept(accessiblePaths);
        checkUnprotected.accept(inaccessiblePaths);

        // API protections can be dynamically enabled
        restController.getApiProtections().setEnabled(true);
        checkUnprotected.accept(accessiblePaths);
        checkProtected.accept(inaccessiblePaths);

        // API protections can be dynamically disabled
        restController.getApiProtections().setEnabled(false);
        checkUnprotected.accept(accessiblePaths);
        checkUnprotected.accept(inaccessiblePaths);
    }

    public void testGetAllHandlersPreservesMultiValueParams() {
        restController.registerHandler(new Route(GET, "/{index}"), (request, channel, client) -> {});

        var params = RequestParams.of(Map.of("format", List.of("json", "yaml")));
        var it = restController.getAllHandlers(params, "/my-index");
        while (it.hasNext()) {
            it.next();
        }

        // Multi-values must survive the per-iteration reset that PathTrie triggers
        assertThat(params.getAll("format"), equalTo(List.of("json", "yaml")));
    }

    private RestController restControllerAllowingSafelistedContentTypes() {
        return new RestController(new RestInterceptor() {
            @Override
            public void intercept(RestRequest request, RestChannel channel, RestHandler targetHandler, ActionListener<Boolean> listener) {
                listener.onResponse(Boolean.TRUE);
            }

            @Override
            public boolean allowsBrowserSafelistedContentType(RestRequest request) {
                return true;
            }
        }, client, circuitBreakerService, usageService, telemetryProvider);
    }

    private RestRequest formPostRequest(String path, String body, String contentType) {
        return formRequest(POST, path, body, contentType);
    }

    private RestRequest formRequest(RestRequest.Method method, String path, String body, String contentType) {
        return new FakeRestRequest.Builder(xContentRegistry()).withPath(path)
            .withMethod(method)
            .withContent(new BytesArray(body), null)
            .withHeaders(Collections.singletonMap("Content-Type", Collections.singletonList(contentType)))
            .build();
    }

    private static final class FormEncodedHandler extends BaseRestHandler {
        private final List<Route> routes;
        private final Consumer<RestRequest> requestAssertions;

        private FormEncodedHandler(List<Route> routes) {
            this(routes, request -> {});
        }

        private FormEncodedHandler(List<Route> routes, Consumer<RestRequest> requestAssertions) {
            this.routes = routes;
            this.requestAssertions = requestAssertions;
        }

        @Override
        public String getName() {
            return "formEncodedHandler";
        }

        @Override
        public List<Route> routes() {
            return routes;
        }

        @Override
        public boolean supportsReadOnlyFormEncodedPostBody() {
            return true;
        }

        @Override
        public boolean canTripCircuitBreaker() {
            return false;
        }

        @Override
        protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
            requestAssertions.accept(request);
            return channel -> channel.sendResponse(new RestResponse(RestStatus.OK, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
        }
    }

    private static final class DirectlyRegisteredFormEncodedHandler implements RestHandler {
        @Override
        public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) {
            throw new AssertionError("directly registered form-encoded POST handler should be rejected during registration");
        }

        @Override
        public boolean supportsReadOnlyFormEncodedPostBody() {
            return true;
        }
    }

    @ServerlessScope(Scope.PUBLIC)
    private static final class PublicRestHandler extends BaseRestHandler {
        @Override
        public String getName() {
            return "publicRestHandler";
        }

        @Override
        public List<Route> routes() {
            return List.of(new Route(GET, "/public"));
        }

        @Override
        protected BaseRestHandler.RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
            return restChannel -> { restChannel.sendResponse(new RestResponse(RestStatus.OK, "ok")); };
        }
    }

    @ServerlessScope(Scope.INTERNAL)
    private static final class InternalRestHandler extends BaseRestHandler {
        @Override
        public String getName() {
            return "internalRestHandler";
        }

        @Override
        public List<Route> routes() {
            return List.of(new Route(GET, "/internal"));
        }

        @Override
        protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
            return restChannel -> { restChannel.sendResponse(new RestResponse(RestStatus.OK, "ok")); };
        }
    }

    private static final class HiddenRestHandler extends BaseRestHandler {
        @Override
        public String getName() {
            return "hiddenRestHandler";
        }

        @Override
        public List<Route> routes() {
            return List.of(new Route(GET, "/hidden"));
        }

        @Override
        protected BaseRestHandler.RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) {
            return restChannel -> { restChannel.sendResponse(new RestResponse(RestStatus.OK, "ok")); };
        }
    }

    private static final class TestHttpServerTransport extends AbstractLifecycleComponent implements HttpServerTransport {

        TestHttpServerTransport() {}

        @Override
        protected void doStart() {}

        @Override
        protected void doStop() {}

        @Override
        protected void doClose() {}

        @Override
        public BoundTransportAddress boundAddress() {
            TransportAddress transportAddress = buildNewFakeTransportAddress();
            return new BoundTransportAddress(new TransportAddress[] { transportAddress }, transportAddress);
        }

        @Override
        public HttpInfo info() {
            return null;
        }

        @Override
        public HttpStats stats() {
            return null;
        }
    }

    public static final class AssertingChannel extends AbstractRestChannel {

        private final RestStatus expectedStatus;
        private final AtomicReference<RestResponse> responseReference = new AtomicReference<>();

        public AssertingChannel(RestRequest request, boolean detailedErrorsEnabled, RestStatus expectedStatus) {
            super(request, detailedErrorsEnabled);
            this.expectedStatus = expectedStatus;
        }

        @Override
        public void sendResponse(RestResponse response) {
            assertEquals(expectedStatus, response.status());
            responseReference.set(response);
        }

        RestResponse getRestResponse() {
            return responseReference.get();
        }

        boolean getSendResponseCalled() {
            return getRestResponse() != null;
        }
    }

    private static class ExceptionThrowingChannel extends AbstractRestChannel {

        protected ExceptionThrowingChannel(RestRequest request, boolean detailedErrorsEnabled) {
            super(request, detailedErrorsEnabled);
        }

        @Override
        public void sendResponse(RestResponse response) {
            try {
                throw new IllegalStateException("always throwing an exception for testing");
            } finally {
                // the production implementation in DefaultRestChannel always releases the output buffer, so we must too
                releaseOutputBuffer();
            }
        }
    }

    private static RestRequest testRestRequest(String path, String content, XContentType xContentType) {
        FakeRestRequest.Builder builder = new FakeRestRequest.Builder(NamedXContentRegistry.EMPTY);
        builder.withPath(path);
        builder.withContent(new BytesArray(content), xContentType);
        if (randomBoolean()) {
            return builder.build();
        } else {
            return new RestRequest(builder.build());
        }
    }
}
