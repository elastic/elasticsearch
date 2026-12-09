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
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStream;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.path.PathTrie;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ParsedContentReservation;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.core.Streams;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.UpdateForV10;
import org.elasticsearch.http.HttpHeadersValidationException;
import org.elasticsearch.http.HttpRouteStats;
import org.elasticsearch.http.HttpRouteStatsTracker;
import org.elasticsearch.http.HttpServerTransport;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.rest.RestHandler.Route;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.instrumentation.HttpServerInstrumentation;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.usage.SearchUsageHolder;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.elasticsearch.indices.SystemIndices.EXTERNAL_SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY;
import static org.elasticsearch.indices.SystemIndices.SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY;
import static org.elasticsearch.rest.RestResponse.TEXT_CONTENT_TYPE;
import static org.elasticsearch.rest.RestStatus.BAD_REQUEST;
import static org.elasticsearch.rest.RestStatus.INTERNAL_SERVER_ERROR;
import static org.elasticsearch.rest.RestStatus.METHOD_NOT_ALLOWED;
import static org.elasticsearch.rest.RestStatus.NOT_ACCEPTABLE;
import static org.elasticsearch.rest.RestStatus.OK;

public class RestController implements HttpServerTransport.Dispatcher {

    private static final Logger logger = LogManager.getLogger(RestController.class);
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(RestController.class);
    /**
     * list of browser safelisted media types - not allowed on Content-Type header
     * https://fetch.spec.whatwg.org/#cors-safelisted-request-header
     */
    static final String FORM_URLENCODED_MEDIA_TYPE = "application/x-www-form-urlencoded";
    static final Set<String> SAFELISTED_MEDIA_TYPES = Set.of(FORM_URLENCODED_MEDIA_TYPE, "multipart/form-data", "text/plain");

    static final String ELASTIC_PRODUCT_HTTP_HEADER = "X-elastic-product";
    static final String ELASTIC_PRODUCT_HTTP_HEADER_VALUE = "Elasticsearch";
    static final Set<String> RESERVED_PATHS = Set.of("/__elb_health__", "/__elb_health__/zk", "/_health", "/_health/zk");
    private static final BytesReference FAVICON_RESPONSE;
    public static final String STATUS_CODE_KEY = "es_rest_status_code";
    public static final String HANDLER_NAME_KEY = "es_rest_handler_name";
    public static final String REQUEST_METHOD_KEY = "es_rest_request_method";
    public static final String ERROR_TRACE_PARAM = "error_trace";
    public static final boolean ERROR_TRACE_DEFAULT = false;
    // RestRequest ids are only unique within a JVM, the prefix makes Task.REST_REQUEST_ID unique across nodes
    private static final String REST_REQUEST_ID_PREFIX = UUIDs.randomBase64UUID() + "-";

    static {
        try (InputStream stream = RestController.class.getResourceAsStream("/config/favicon.ico")) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            Streams.copy(stream, out);
            FAVICON_RESPONSE = new BytesArray(out.toByteArray());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private final PathTrie<MethodHandlers> handlers = new PathTrie<>(RestUtils.REST_DECODER);

    private final RestInterceptor interceptor;

    private final NodeClient client;

    private final CircuitBreakerService circuitBreakerService;

    private final UsageService usageService;
    private final HttpServerInstrumentation instrumentation;
    private final LongCounter requestsCounter;
    // If true, the ServerlessScope annotations will be enforced
    private final ServerlessApiProtections apiProtections;

    public static final String METRIC_REQUESTS_TOTAL = "es.rest.requests.total";

    public RestController(
        RestInterceptor restInterceptor,
        NodeClient client,
        CircuitBreakerService circuitBreakerService,
        UsageService usageService,
        TelemetryProvider telemetryProvider
    ) {
        this.usageService = usageService;
        this.instrumentation = telemetryProvider.getHttpServerInstrumentation();
        this.requestsCounter = telemetryProvider.getMeterRegistry()
            .registerLongCounter(METRIC_REQUESTS_TOTAL, "The total number of rest requests/responses processed", "unit");
        if (restInterceptor == null) {
            restInterceptor = (request, channel, targetHandler, listener) -> listener.onResponse(Boolean.TRUE);
        }
        this.interceptor = restInterceptor;
        this.client = client;
        this.circuitBreakerService = circuitBreakerService;
        registerHandlerNoWrap(RestRequest.Method.GET, "/favicon.ico", RestApiVersion.current(), new RestFavIconHandler());
        this.apiProtections = new ServerlessApiProtections(false);
    }

    public ServerlessApiProtections getApiProtections() {
        return apiProtections;
    }

    /**
     * Registers a REST handler to be executed when the provided {@code method} and {@code path} match the request.
     *
     * @param method GET, POST, etc.
     * @param path Path to handle (e.g. "/{index}/{type}/_bulk")
     * @param version API version to handle (e.g. RestApiVersion.V_8)
     * @param handler The handler to actually execute
     * @param deprecationMessage The message to log and send as a header in the response
     * @param deprecationLevel The deprecation log level to use for the deprecation warning, either WARN or CRITICAL
     */
    protected void registerAsDeprecatedHandler(
        RestRequest.Method method,
        String path,
        RestApiVersion version,
        RestHandler handler,
        String deprecationMessage,
        Level deprecationLevel
    ) {
        assert (handler instanceof DeprecationRestHandler) == false;
        if (RestApiVersion.onOrAfter(RestApiVersion.minimumSupported()).test(version)) {
            registerHandler(
                method,
                path,
                version,
                new DeprecationRestHandler(
                    handler,
                    method,
                    path,
                    deprecationLevel,
                    deprecationMessage,
                    deprecationLogger,
                    version != RestApiVersion.current()
                )
            );
        }
    }

    /**
     * Registers a REST handler to be executed when the provided {@code method} and {@code path} match the request, or when provided
     * with {@code replacedMethod} and {@code replacedPath}. Expected usage:
     * <pre><code>
     * // remove deprecation in next major release
     * controller.registerAsDeprecatedHandler(POST, "/_forcemerge", RestApiVersion.V_8, someHandler,
     *                                        POST, "/_optimize", RestApiVersion.V_7);
     * controller.registerAsDeprecatedHandler(POST, "/{index}/_forcemerge", RestApiVersion.V_8, someHandler,
     *                                        POST, "/{index}/_optimize", RestApiVersion.V_7);
     * </code></pre>
     * <p>
     * The registered REST handler ({@code method} with {@code path}) is a normal REST handler that is not deprecated and it is
     * replacing the deprecated REST handler ({@code replacedMethod} with {@code replacedPath}) that is using the <em>same</em>
     * {@code handler}.
     * <p>
     * Deprecated REST handlers without a direct replacement should be deprecated directly using {@link #registerAsDeprecatedHandler}
     * and a specific message.
     *
     * @param method GET, POST, etc.
     * @param path Path to handle (e.g. "/_forcemerge")
     * @param version API version to handle (e.g. RestApiVersion.V_8)
     * @param handler The handler to actually execute
     * @param replacedMethod GET, POST, etc.
     * @param replacedPath <em>Replaced</em> path to handle (e.g. "/_optimize")
     * @param replacedVersion <em>Replaced</em> API version to handle (e.g. RestApiVersion.V_7)
     */
    protected void registerAsReplacedHandler(
        RestRequest.Method method,
        String path,
        RestApiVersion version,
        RestHandler handler,
        RestRequest.Method replacedMethod,
        String replacedPath,
        RestApiVersion replacedVersion,
        String replacedMessage,
        Level deprecationLevel
    ) {
        registerHandler(method, path, version, handler);
        registerAsDeprecatedHandler(replacedMethod, replacedPath, replacedVersion, handler, replacedMessage, deprecationLevel);
    }

    /**
     * Registers a REST handler to be executed when one of the provided methods and path match the request.
     *
     * @param method GET, POST, etc.
     * @param path Path to handle (e.g. "/{index}/{type}/_bulk")
     * @param version API version to handle (e.g. RestApiVersion.V_8)
     * @param handler The handler to actually execute
     */
    protected void registerHandler(RestRequest.Method method, String path, RestApiVersion version, RestHandler handler) {
        validateReadOnlyFormEncodedPostBodySupport(handler, method, path, version);
        if (handler instanceof BaseRestHandler) {
            usageService.addRestHandler((BaseRestHandler) handler);
        }
        registerHandlerNoWrap(method, path, version, handler);
    }

    private void registerHandlerNoWrap(RestRequest.Method method, String path, RestApiVersion version, RestHandler handler) {
        assert RestApiVersion.minimumSupported() == version || RestApiVersion.current() == version
            : "REST API compatibility is only supported for version "
                + RestApiVersion.minimumSupported().major
                + " [method="
                + method
                + ", path="
                + path
                + ", handler="
                + handler.getClass().getCanonicalName()
                + "]";

        if (RESERVED_PATHS.contains(path)) {
            throw new IllegalArgumentException("path [" + path + "] is a reserved path and may not be registered");
        }
        // the HTTP OPTIONS method is treated internally, not by handlers, see {@code #handleNoHandlerFound}
        assert method != RestRequest.Method.OPTIONS : "There should be no handlers registered for the OPTIONS HTTP method";
        handlers.insertOrUpdate(
            path,
            new MethodHandlers(path).addMethod(method, version, handler),
            (handlers, ignoredHandler) -> handlers.addMethod(method, version, handler)
        );
    }

    public void registerHandler(final Route route, final RestHandler handler) {
        if (route.hasReplacement()) {
            Route replaced = route.getReplacedRoute();
            registerAsReplacedHandler(
                route.getMethod(),
                route.getPath(),
                route.getRestApiVersion(),
                handler,
                replaced.getMethod(),
                replaced.getPath(),
                replaced.getRestApiVersion(),
                replaced.getDeprecationMessage(),
                replaced.getDeprecationLevel()
            );
        } else if (route.isDeprecated()) {
            registerAsDeprecatedHandler(
                route.getMethod(),
                route.getPath(),
                route.getRestApiVersion(),
                handler,
                route.getDeprecationMessage(),
                route.getDeprecationLevel()
            );
        } else {
            // it's just a normal route
            registerHandler(route.getMethod(), route.getPath(), route.getRestApiVersion(), handler);
        }
    }

    /**
     * Registers a REST handler with the controller. The REST handler declares the {@code method}
     * and {@code path} combinations.
     */
    public void registerHandler(final RestHandler handler) {
        handler.routes().forEach(route -> registerHandler(route, handler));
    }

    private static void validateReadOnlyFormEncodedPostBodySupport(
        RestHandler handler,
        RestRequest.Method method,
        String path,
        RestApiVersion version
    ) {
        if (handler.supportsReadOnlyFormEncodedPostBody() == false) {
            return;
        }

        final List<Route> routes = declaredRoutes(handler);
        validateOnlyGetAndPostRoutesAreDeclared(handler, routes);
        validatePostRouteIsDeclared(handler, routes);
        validatePostRoutesHaveMatchingGetRoutes(handler, routes);
        validateAllRoutesAreDeclaredByHandlerRoutes(handler, routes, method, path, version);
    }

    /**
     * Checks that every declared route uses a method compatible with the read-only form POST contract.
     */
    private static void validateOnlyGetAndPostRoutesAreDeclared(RestHandler handler, List<Route> routes) {
        final String handlerName = handler.getConcreteRestHandler().getClass().getName();
        for (Route route : routes) {
            if (route.getMethod() != RestRequest.Method.GET && route.getMethod() != RestRequest.Method.POST) {
                throw new IllegalArgumentException(
                    "handler ["
                        + handlerName
                        + "] supports read-only form-encoded POST bodies but route ["
                        + route.getMethod()
                        + " "
                        + route.getPath()
                        + "] is not a GET or POST route"
                );
            }
        }
    }

    /**
     * Checks that the opted-in handler declares at least one {@code POST} route.
     */
    private static void validatePostRouteIsDeclared(RestHandler handler, List<Route> routes) {
        final boolean foundPostRoute = routes.stream().anyMatch(route -> route.getMethod() == RestRequest.Method.POST);
        if (foundPostRoute == false) {
            throw new IllegalArgumentException(
                "handler ["
                    + handler.getConcreteRestHandler().getClass().getName()
                    + "] supports read-only form-encoded POST bodies but does not define any POST routes"
            );
        }
    }

    /**
     * Checks that every declared {@code POST} route has a matching {@code GET} route.
     */
    private static void validatePostRoutesHaveMatchingGetRoutes(RestHandler handler, List<Route> routes) {
        final String handlerName = handler.getConcreteRestHandler().getClass().getName();
        for (Route route : routes) {
            if (route.getMethod() == RestRequest.Method.GET) {
                continue;
            }
            final boolean hasMatchingGetRoute = routes.stream()
                .anyMatch(
                    candidate -> candidate.getMethod() == RestRequest.Method.GET
                        && candidate.getPath().equals(route.getPath())
                        && candidate.getRestApiVersion() == route.getRestApiVersion()
                );
            if (hasMatchingGetRoute == false) {
                throw new IllegalArgumentException(
                    "handler ["
                        + handlerName
                        + "] supports read-only form-encoded POST bodies but route ["
                        + route.getMethod()
                        + " "
                        + route.getPath()
                        + "] does not have a matching GET route"
                );
            }
        }
    }

    /**
     * Prevents callers of {@link #registerHandler(RestRequest.Method, String, RestApiVersion, RestHandler)} from registering a
     * form-enabled route that the handler did not declare in {@link RestHandler#routes()}.
     */
    private static void validateAllRoutesAreDeclaredByHandlerRoutes(
        RestHandler handler,
        List<Route> routes,
        RestRequest.Method method,
        String path,
        RestApiVersion version
    ) {
        final boolean registeredRouteIsDeclared = routes.stream().anyMatch(route -> routeMatches(route, method, path, version));
        if (registeredRouteIsDeclared == false) {
            throw new IllegalArgumentException(
                "handler ["
                    + handler.getConcreteRestHandler().getClass().getName()
                    + "] supports read-only form-encoded POST bodies but registered route ["
                    + method
                    + " "
                    + path
                    + "] is not declared by the handler"
            );
        }
    }

    private static List<Route> declaredRoutes(RestHandler handler) {
        return handler.routes()
            .stream()
            .flatMap(
                route -> route.hasReplacement() ? Stream.of(route, Objects.requireNonNull(route.getReplacedRoute())) : Stream.of(route)
            )
            .toList();
    }

    private static boolean routeMatches(Route route, RestRequest.Method method, String path, RestApiVersion version) {
        return route.getMethod() == method && route.getPath().equals(path) && route.getRestApiVersion() == version;
    }

    @Override
    public void dispatchRequest(RestRequest request, RestChannel channel, ThreadContext threadContext) {
        threadContext.addResponseHeader(ELASTIC_PRODUCT_HTTP_HEADER, ELASTIC_PRODUCT_HTTP_HEADER_VALUE);
        try {
            tryAllHandlers(request, channel, threadContext);
        } catch (Exception e) {
            try {
                sendFailure(channel, e);
            } catch (Exception inner) {
                inner.addSuppressed(e);
                logger.error(() -> "failed to send failure response for uri [" + request.uri() + "]", inner);
            }
        }
    }

    @Override
    public void dispatchBadRequest(final RestChannel channel, final ThreadContext threadContext, final Throwable cause) {
        threadContext.addResponseHeader(ELASTIC_PRODUCT_HTTP_HEADER, ELASTIC_PRODUCT_HTTP_HEADER_VALUE);
        try {
            final Exception e;
            if (cause == null) {
                e = new ElasticsearchException("unknown cause");
            } else if (cause instanceof Exception) {
                e = (Exception) cause;
            } else {
                e = new ElasticsearchException(cause);
            }
            // unless it's a http headers validation error, we consider any exceptions encountered so far during request processing
            // to be a problem of invalid/malformed request (hence the RestStatus#BAD_REQEST (400) HTTP response code)
            if (e instanceof HttpHeadersValidationException) {
                sendFailure(channel, (Exception) e.getCause());
            } else {
                channel.sendResponse(new RestResponse(channel, BAD_REQUEST, e));
                recordRequestMetric(BAD_REQUEST, requestsCounter);
            }
        } catch (final IOException e) {
            if (cause != null) {
                e.addSuppressed(cause);
            }
            logger.warn("failed to send bad request response", e);
            channel.sendResponse(new RestResponse(INTERNAL_SERVER_ERROR, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            recordRequestMetric(INTERNAL_SERVER_ERROR, requestsCounter);
        }
    }

    public boolean checkSupported(
        RestRequest.Method method,
        String path,
        Set<String> parameters,
        Set<String> capabilities,
        RestApiVersion restApiVersion
    ) {
        Iterator<MethodHandlers> allHandlers = getAllHandlers(null, path);
        while (allHandlers.hasNext()) {
            RestHandler handler;
            MethodHandlers handlers = allHandlers.next();
            if (handlers == null) {
                handler = null;
            } else {
                handler = handlers.getHandler(method, restApiVersion);
            }

            if (handler != null) {
                return handler.supportsQueryParameters(parameters) && handler.supportedCapabilities().containsAll(capabilities);
            }
        }
        return false;
    }

    @Override
    public Map<String, HttpRouteStats> getStats() {
        final Iterator<MethodHandlers> methodHandlersIterator = handlers.allNodeValues();
        final SortedMap<String, HttpRouteStats> allStats = new TreeMap<>();
        while (methodHandlersIterator.hasNext()) {
            final MethodHandlers mh = methodHandlersIterator.next();
            final HttpRouteStats stats = mh.getStats();
            if (stats.requestCount() > 0 || stats.responseCount() > 0) {
                allStats.put(mh.getPath(), stats);
            }
        }
        return Collections.unmodifiableSortedMap(allStats);
    }

    private void maybeAggregateAndDispatchRequest(
        RestRequest restRequest,
        RestChannel restChannel,
        RestHandler handler,
        MethodHandlers methodHandlers,
        ThreadContext threadContext
    ) throws Exception {
        if (handler.supportsContentStream()) {
            dispatchRequest(restRequest, restChannel, handler, methodHandlers, threadContext);
        } else {
            RestContentAggregator.aggregate(restRequest, (aggregatedRequest) -> {
                try {
                    dispatchRequest(aggregatedRequest, restChannel, handler, methodHandlers, threadContext);
                } catch (Exception e) {
                    throw new ElasticsearchException(e);
                }
            });
        }
    }

    private void dispatchRequest(
        RestRequest request,
        RestChannel channel,
        RestHandler handler,
        MethodHandlers methodHandlers,
        ThreadContext threadContext
    ) throws Exception {
        final boolean consumeFormEncodedBodyParameters;
        if (request.hasContent()) {
            final boolean isBrowserSafelistedContentType = isBrowserSafelistedContentType(request);
            consumeFormEncodedBodyParameters = isBrowserSafelistedContentType
                && request.method() == RestRequest.Method.POST
                && handler.supportsReadOnlyFormEncodedPostBody()
                && isFormEncodedBody(request)
                && interceptor.allowsBrowserSafelistedContentType(request);
            if ((isBrowserSafelistedContentType && consumeFormEncodedBodyParameters == false)
                || (consumeFormEncodedBodyParameters == false && handler.mediaTypesValid(request) == false)) {
                sendContentTypeErrorMessage(request.getAllHeaderValues("Content-Type"), channel);
                return;
            }
        } else {
            consumeFormEncodedBodyParameters = false;
        }
        RestChannel responseChannel = channel;
        if (apiProtections.isEnabled()) {
            Scope scope = handler.getServerlessScope();
            if (scope == null) {
                handleServerlessRequestToProtectedResource(request.uri(), request.method(), responseChannel);
                return;
            }
        }
        final int contentLength = request.isFullContent() ? request.contentLength() : 0;
        try {
            if (handler.canTripCircuitBreaker() || contentLength > ParsedContentReservation.NON_TRIPPING_ALLOWANCE_BYTES) {
                inFlightRequestsBreaker(circuitBreakerService).addEstimateBytesAndMaybeBreak(contentLength, "<http_request>");
            } else {
                inFlightRequestsBreaker(circuitBreakerService).addWithoutBreaking(contentLength);
            }
            // Parsing the content can take far more heap than the content itself, so the request's parsers charge for what they read, and
            // the charge is held until the response is sent, like the in-flight bytes, or until the work that keeps the parsed request ends
            // if that is later, see ParsedContentReservation#hold. Only content or a source parameter is parsed.
            final ParsedContentReservation parsedContentReservation = request.hasContentOrSourceParam()
                ? new ParsedContentReservation(circuitBreakerService.getBreaker(CircuitBreaker.REQUEST), handler.canTripCircuitBreaker())
                : null;
            // iff we could reserve bytes for the request we need to send the response also over this channel
            responseChannel = new ResourceHandlingHttpChannel(
                channel,
                circuitBreakerService,
                contentLength,
                parsedContentReservation,
                methodHandlers
            );
            if (parsedContentReservation != null) {
                request.setParsedContentReservation(parsedContentReservation);
                threadContext.putTransient(ParsedContentReservation.TRANSIENT_NAME, parsedContentReservation);
            }

            if (handler.allowSystemIndexAccessByDefault() == false) {
                // The ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER indicates that the request is coming from an Elastic product and
                // therefore we should allow a subset of external system index access.
                // This header is intended for internal use only.
                final String prodOriginValue = request.header(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER);
                if (prodOriginValue != null) {
                    threadContext.putHeader(SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.TRUE.toString());
                    threadContext.putHeader(EXTERNAL_SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, prodOriginValue);
                } else {
                    threadContext.putHeader(SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.FALSE.toString());
                }
            } else {
                threadContext.putHeader(SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.TRUE.toString());
            }

            if (apiProtections.isEnabled()) {
                // API protections are only enabled in serverless; therefore we can use this as an indicator to mark the
                // request as a serverless mode request here, so downstream handlers can use the marker
                request.markAsServerlessRequest();
                logger.trace("Marked request for uri [{}] as serverless request", request.uri());
            }

            if (consumeFormEncodedBodyParameters) {
                request.consumeFormEncodedBodyParameters();
            }

            final var finalChannel = responseChannel;
            this.interceptor.intercept(request, responseChannel, handler.getConcreteRestHandler(), new ActionListener<>() {
                @Override
                public void onResponse(Boolean processRequest) {
                    if (processRequest) {
                        try {
                            validateRequest(request, handler, client);
                            handler.handleRequest(request, finalChannel, client);
                        } catch (Exception e) {
                            onFailure(e);
                        }
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    try {
                        sendFailure(finalChannel, e);
                    } catch (IOException ex) {
                        logger.info("Failed to send error [{}] to HTTP client", ex.toString());
                    }
                }
            });
        } catch (Exception e) {
            sendFailure(responseChannel, e);
        }
    }

    /**
     * Validates that the request should be allowed. Throws an exception if the request should be rejected.
     */
    @SuppressWarnings("unused")
    protected void validateRequest(RestRequest request, RestHandler handler, NodeClient client) throws ElasticsearchStatusException {}

    private void sendFailure(RestChannel responseChannel, Exception e) throws IOException {
        var restResponse = new RestResponse(responseChannel, e);
        responseChannel.sendResponse(restResponse);
        recordRequestMetric(restResponse.status(), requestsCounter);
    }

    /**
     * Browser-safelisted content types can be submitted cross-origin without a CORS preflight.
     * See https://fetch.spec.whatwg.org/#cors-safelisted-request-header.
     */
    private static boolean isBrowserSafelistedContentType(RestRequest request) {
        return request.getParsedContentType() != null
            && SAFELISTED_MEDIA_TYPES.contains(request.getParsedContentType().mediaTypeWithoutParameters());
    }

    private static boolean isFormEncodedBody(RestRequest request) {
        return request.getParsedContentType() != null
            && FORM_URLENCODED_MEDIA_TYPE.equals(request.getParsedContentType().mediaTypeWithoutParameters());
    }

    private boolean handleNoHandlerFound(String rawPath, RestRequest.Method method, String uri, RestChannel channel) {
        // Get the map of matching handlers for a request, for the full set of HTTP methods.
        final Set<RestRequest.Method> validMethodSet = getValidHandlerMethodSet(rawPath);
        if (validMethodSet.contains(method) == false) {
            if (method == RestRequest.Method.OPTIONS) {
                startInstrumentation(channel);
                handleOptionsRequest(channel, validMethodSet);
                return true;
            }
            if (validMethodSet.isEmpty() == false) {
                // If an alternative handler for an explicit path is registered to a
                // different HTTP method than the one supplied - return a 405 Method
                // Not Allowed error.
                startInstrumentation(channel);
                handleUnsupportedHttpMethod(uri, method, channel, validMethodSet, null);
                return true;
            }
        }
        return false;
    }

    private void startInstrumentation(RestChannel channel) {
        startInstrumentation(channel, null);
    }

    private void startInstrumentation(RestChannel channel, @Nullable String restPath) {
        this.instrumentation.start(channel.request(), restPath);
    }

    private void recordInstrumentationException(RestChannel channel, Throwable e) {
        this.instrumentation.recordException(channel.request(), e);
    }

    private static void sendContentTypeErrorMessage(@Nullable List<String> contentTypeHeader, RestChannel channel) throws IOException {
        final String errorMessage;
        if (contentTypeHeader == null) {
            errorMessage = "Content-Type header is missing";
        } else {
            errorMessage = "Content-Type header [" + Strings.collectionToCommaDelimitedString(contentTypeHeader) + "] is not supported";
        }

        channel.sendResponse(RestResponse.createSimpleErrorResponse(channel, NOT_ACCEPTABLE, errorMessage));
    }

    private void tryAllHandlers(final RestRequest request, final RestChannel channel, final ThreadContext threadContext) throws Exception {
        try {
            validateErrorTrace(request, channel);
        } catch (IllegalArgumentException e) {
            startInstrumentation(channel);
            channel.sendResponse(RestResponse.createSimpleErrorResponse(channel, BAD_REQUEST, e.getMessage()));
            recordRequestMetric(BAD_REQUEST, requestsCounter);
            return;
        }

        final String rawPath = request.rawPath();
        final String uri = request.uri();
        final RestRequest.Method requestMethod;

        RestApiVersion restApiVersion = request.getRestApiVersion();
        try {
            // Resolves the HTTP method and fails if the method is invalid
            requestMethod = request.method();
            // Loop through all possible handlers, attempting to dispatch the request
            Iterator<MethodHandlers> allHandlers = getAllHandlers(request.params(), rawPath);
            while (allHandlers.hasNext()) {
                final RestHandler handler;
                final MethodHandlers handlers = allHandlers.next();
                if (handlers == null) {
                    handler = null;
                } else {
                    handler = handlers.getHandler(requestMethod, restApiVersion);
                }
                if (handler == null) {
                    if (handleNoHandlerFound(rawPath, requestMethod, uri, channel)) {
                        return;
                    }
                } else {
                    startInstrumentation(channel, handlers.getPath());
                    // record the route and request ID for annotating profiling data with it
                    if (threadContext.getHeader(Task.REST_ROUTE) == null) {
                        threadContext.putHeader(Task.REST_ROUTE, requestMethod.name() + " " + handlers.getPath());
                    }
                    if (threadContext.getHeader(Task.REST_REQUEST_ID) == null) {
                        threadContext.putHeader(Task.REST_REQUEST_ID, REST_REQUEST_ID_PREFIX + request.getRequestId());
                    }
                    var decoratedChannel = new MeteringRestChannelDecorator(channel, requestsCounter, handler.getConcreteRestHandler());
                    maybeAggregateAndDispatchRequest(request, decoratedChannel, handler, handlers, threadContext);
                    return;
                }
            }
        } catch (final IllegalArgumentException e) {
            startInstrumentation(channel);
            recordInstrumentationException(channel, e);
            handleUnsupportedHttpMethod(uri, null, channel, getValidHandlerMethodSet(rawPath), e);
            return;
        }
        // If request has not been handled, fallback to a bad request error.
        startInstrumentation(channel);
        handleBadRequest(uri, requestMethod, channel);
    }

    private static void validateErrorTrace(RestRequest request, RestChannel channel) {
        // error_trace cannot be used when we disable detailed errors
        // we consume the error_trace parameter first to ensure that it is always consumed
        if (request.paramAsBoolean(ERROR_TRACE_PARAM, ERROR_TRACE_DEFAULT) && channel.detailedErrorsEnabled() == false) {
            throw new IllegalArgumentException("error traces in responses are disabled.");
        }
    }

    Iterator<MethodHandlers> getAllHandlers(@Nullable RequestParams requestParamsRef, String rawPath) {
        final Supplier<Map<String, String>> paramsSupplier;
        if (requestParamsRef == null) {
            paramsSupplier = () -> null;
        } else {
            // Between retrieving the correct path, we need to reset the parameters,
            // otherwise parameters are parsed out of the URI that aren't actually handled.
            final RequestParams originalParams = RequestParams.copyOf(requestParamsRef);
            paramsSupplier = () -> {
                // PathTrie modifies the request, so reset the params between each iteration
                requestParamsRef.clear();
                requestParamsRef.putAll(originalParams);
                return requestParamsRef;
            };
        }
        // we use rawPath since we don't want to decode it while processing the path resolution
        // so we can handle things like:
        // my_index/my_type/http%3A%2F%2Fwww.google.com
        return handlers.retrieveAll(rawPath, paramsSupplier);
    }

    /**
     * Returns the holder for search usage statistics, to be used to track search usage when parsing
     * incoming search requests from the relevant REST endpoints. This is exposed for plugins that
     * expose search functionalities which need to contribute to the search usage statistics.
     */
    public SearchUsageHolder getSearchUsageHolder() {
        return usageService.getSearchUsageHolder();
    }

    /**
     * Handle requests to a valid REST endpoint using an unsupported HTTP
     * method. A 405 HTTP response code is returned, and the response 'Allow'
     * header includes a list of valid HTTP methods for the endpoint (see
     * <a href="https://tools.ietf.org/html/rfc2616#section-10.4.6">HTTP/1.1 -
     * 10.4.6 - 405 Method Not Allowed</a>).
     */
    private void handleUnsupportedHttpMethod(
        String uri,
        @Nullable RestRequest.Method method,
        final RestChannel channel,
        final Set<RestRequest.Method> validMethodSet,
        @Nullable final IllegalArgumentException exception
    ) {
        try {
            final StringBuilder msg = new StringBuilder();
            if (exception == null) {
                msg.append("Incorrect HTTP method for uri [").append(uri);
                msg.append("] and method [").append(method).append("]");
            } else {
                msg.append(exception.getMessage());
            }
            if (validMethodSet.isEmpty() == false) {
                msg.append(", allowed: ").append(validMethodSet);
            }
            RestResponse restResponse = RestResponse.createSimpleErrorResponse(channel, METHOD_NOT_ALLOWED, msg.toString());
            if (validMethodSet.isEmpty() == false) {
                restResponse.addHeader("Allow", Strings.collectionToDelimitedString(validMethodSet, ","));
            }
            channel.sendResponse(restResponse);
            recordRequestMetric(METHOD_NOT_ALLOWED, requestsCounter);
        } catch (final IOException e) {
            logger.warn("failed to send bad request response", e);
            channel.sendResponse(new RestResponse(INTERNAL_SERVER_ERROR, RestResponse.TEXT_CONTENT_TYPE, BytesArray.EMPTY));
            recordRequestMetric(INTERNAL_SERVER_ERROR, requestsCounter);
        }
    }

    /**
     * Handle HTTP OPTIONS requests to a valid REST endpoint. A 200 HTTP
     * response code is returned, and the response 'Allow' header includes a
     * list of valid HTTP methods for the endpoint (see
     * <a href="https://tools.ietf.org/html/rfc2616#section-9.2">HTTP/1.1 - 9.2
     * - Options</a>).
     */
    private void handleOptionsRequest(RestChannel channel, Set<RestRequest.Method> validMethodSet) {
        RestResponse restResponse = new RestResponse(OK, TEXT_CONTENT_TYPE, BytesArray.EMPTY);
        // When we have an OPTIONS HTTP request and no valid handlers, simply send OK by default (with the Access Control Origin header
        // which gets automatically added).
        if (validMethodSet.isEmpty() == false) {
            restResponse.addHeader("Allow", Strings.collectionToDelimitedString(validMethodSet, ","));
        }
        channel.sendResponse(restResponse);
        recordRequestMetric(OK, requestsCounter);
    }

    /**
     * Handle a requests with no candidate handlers (return a 400 Bad Request
     * error).
     */
    private void handleBadRequest(String uri, RestRequest.Method method, RestChannel channel) throws IOException {
        try (XContentBuilder builder = channel.newErrorBuilder()) {
            builder.startObject();
            {
                builder.field("error", "no handler found for uri [" + uri + "] and method [" + method + "]");
            }
            builder.endObject();
            channel.sendResponse(new RestResponse(BAD_REQUEST, builder));
            recordRequestMetric(BAD_REQUEST, requestsCounter);
        }
    }

    private void handleServerlessRequestToProtectedResource(String uri, RestRequest.Method method, RestChannel channel) throws IOException {
        String msg = "uri [" + uri + "] with method [" + method + "] exists but is not available when running in serverless mode";
        sendFailure(channel, new ApiNotAvailableException(msg));
    }

    /**
     * Get the valid set of HTTP methods for a REST request.
     */
    private Set<RestRequest.Method> getValidHandlerMethodSet(String rawPath) {
        Set<RestRequest.Method> validMethods = EnumSet.noneOf(RestRequest.Method.class);
        Iterator<MethodHandlers> allHandlers = getAllHandlers(null, rawPath);
        while (allHandlers.hasNext()) {
            final MethodHandlers methodHandlers = allHandlers.next();
            if (methodHandlers != null) {
                validMethods.addAll(methodHandlers.getValidMethods());
            }
        }
        return validMethods;
    }

    private static void recordRequestMetric(RestStatus statusCode, String handlerName, String requestMethod, LongCounter requestsCounter) {
        try {
            Map<String, Object> attributes = Map.of(
                STATUS_CODE_KEY,
                statusCode.getStatus(),
                HANDLER_NAME_KEY,
                handlerName,
                REQUEST_METHOD_KEY,
                requestMethod
            );
            requestsCounter.incrementBy(1, attributes);
        } catch (Exception ex) {
            logger.error("Cannot track request status code", ex);
        }
    }

    private static void recordRequestMetric(RestStatus statusCode, LongCounter requestsCounter) {
        try {
            Map<String, Object> attributes = Map.of(STATUS_CODE_KEY, statusCode.getStatus());
            requestsCounter.incrementBy(1, attributes);
        } catch (Exception ex) {
            logger.error("Cannot track request status code", ex);
        }
    }

    private static class DelegatingRestChannel implements RestChannel {

        private final RestChannel delegate;

        private DelegatingRestChannel(RestChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public String handlerName() {
            return delegate.handlerName();
        }

        @Override
        public XContentBuilder newBuilder() throws IOException {
            return delegate.newBuilder();
        }

        @Override
        public XContentBuilder newErrorBuilder() throws IOException {
            return delegate.newErrorBuilder();
        }

        @Override
        public XContentBuilder newBuilder(@Nullable XContentType xContentType, boolean useFiltering) throws IOException {
            return delegate.newBuilder(xContentType, useFiltering);
        }

        @Override
        public XContentBuilder newBuilder(XContentType xContentType, XContentType responseContentType, boolean useFiltering)
            throws IOException {
            return delegate.newBuilder(xContentType, responseContentType, useFiltering);
        }

        @Override
        public XContentBuilder newBuilder(
            XContentType xContentType,
            XContentType responseContentType,
            boolean useFiltering,
            OutputStream out
        ) throws IOException {
            return delegate.newBuilder(xContentType, responseContentType, useFiltering, out);
        }

        @Override
        public BytesStream bytesOutput() {
            return delegate.bytesOutput();
        }

        @Override
        public void releaseOutputBuffer() {
            delegate.releaseOutputBuffer();
        }

        @Override
        public RestRequest request() {
            return delegate.request();
        }

        @Override
        public boolean detailedErrorsEnabled() {
            return delegate.detailedErrorsEnabled();
        }

        @Override
        public void sendResponse(RestResponse response) {
            delegate.sendResponse(response);
        }
    }

    private static final class MeteringRestChannelDecorator extends DelegatingRestChannel {

        private final LongCounter requestsCounter;
        private final RestHandler restHandler;

        private MeteringRestChannelDecorator(RestChannel delegate, LongCounter requestCounter, RestHandler restHandler) {
            super(delegate);
            this.requestsCounter = requestCounter;
            this.restHandler = restHandler;
        }

        @Override
        public String handlerName() {
            return restHandler.getName();
        }

        @Override
        public void sendResponse(RestResponse response) {
            super.sendResponse(response);
            recordRequestMetric(response.status(), restHandler.getName(), request().method().name(), requestsCounter);
        }
    }

    // exposed for tests; marked as UpdateForV10 because this assertion should have flushed out all double-close bugs by the time v10 is
    // released so we should be able to drop the tests that check we behave reasonably in production on this impossible path
    @UpdateForV10(owner = UpdateForV10.Owner.DISTRIBUTED)
    static boolean PERMIT_DOUBLE_RESPONSE = false;

    private static final class ResourceHandlingHttpChannel extends DelegatingRestChannel {
        private final CircuitBreakerService circuitBreakerService;
        private final int contentLength;
        @Nullable
        private final ParsedContentReservation parsedContentReservation;
        private final HttpRouteStatsTracker statsTracker;
        private final long startTime;
        private final AtomicBoolean responseSent = new AtomicBoolean();

        ResourceHandlingHttpChannel(
            RestChannel delegate,
            CircuitBreakerService circuitBreakerService,
            int contentLength,
            @Nullable ParsedContentReservation parsedContentReservation,
            MethodHandlers methodHandlers
        ) {
            super(delegate);
            this.circuitBreakerService = circuitBreakerService;
            this.contentLength = contentLength;
            this.parsedContentReservation = parsedContentReservation;
            this.statsTracker = methodHandlers.statsTracker();
            this.startTime = rawRelativeTimeInMillis();
        }

        @Override
        public void sendResponse(RestResponse response) {
            boolean success = false;
            try {
                // protect against double-response bugs
                if (responseSent.compareAndSet(false, true) == false) {
                    final var message = "have already sent a response to this request, cannot send another";
                    assert PERMIT_DOUBLE_RESPONSE : message;
                    throw new IllegalStateException(message);
                }
                inFlightRequestsBreaker(circuitBreakerService).addWithoutBreaking(-contentLength);
                Releasables.close(parsedContentReservation);

                statsTracker.addRequestStats(contentLength);
                statsTracker.addResponseTime(rawRelativeTimeInMillis() - startTime);
                if (response.isChunked() == false) {
                    statsTracker.addResponseStats(response.content().length());
                } else {
                    final var responseLengthRecorder = new ResponseLengthRecorder(statsTracker);
                    final var headers = response.getHeaders();
                    response = RestResponse.chunked(
                        response.status(),
                        new AccountingChunkedRestResponseBodyPart(
                            response.chunkedContent(),
                            responseLengthRecorder,
                            circuitBreakerService.getBreaker(CircuitBreaker.REQUEST)
                        ),
                        Releasables.wrap(responseLengthRecorder, response)
                    );
                    for (final var header : headers.entrySet()) {
                        for (final var value : header.getValue()) {
                            response.addHeader(header.getKey(), value);
                        }
                    }
                }
                super.sendResponse(response);
                success = true;
            } finally {
                if (success == false) {
                    releaseOutputBuffer();
                }
            }
        }

        private static long rawRelativeTimeInMillis() {
            return TimeValue.nsecToMSec(System.nanoTime());
        }
    }

    private static class ResponseLengthRecorder extends AtomicReference<HttpRouteStatsTracker> implements Releasable {
        private long responseLength;

        private ResponseLengthRecorder(HttpRouteStatsTracker routeStatsTracker) {
            super(routeStatsTracker);
        }

        @Override
        public void close() {
            // closed just before sending the last chunk, and also when the whole RestResponse is closed since the client might abort the
            // connection before we send the last chunk, in which case we won't have recorded the response in the
            // stats yet; thus we need run-once semantics here:
            final var routeStatsTracker = getAndSet(null);
            if (routeStatsTracker != null) {
                // if we started sending chunks then we're closed on the transport worker, no need for sync
                assert responseLength == 0L || Transports.assertTransportThread();
                routeStatsTracker.addResponseStats(responseLength);
            }
        }

        void addChunkLength(long chunkLength) {
            assert chunkLength >= 0L : chunkLength;
            assert Transports.assertTransportThread(); // always called on the transport worker, no need for sync
            assert get() != null : "already closed";
            responseLength += chunkLength;
        }
    }

    /**
     * Chunks smaller than this are not charged. The HTTP layer asks for chunks of 256 KB, so a chunk only gets this large when it holds one
     * large item, such as a search hit with a large {@code _source}.
     */
    static final int MIN_CHARGED_BYTES = 1 << 20;

    /**
     * Records each chunk's encoded length for the route stats, and charges chunks of at least {@link #MIN_CHARGED_BYTES} to the request
     * breaker until the HTTP layer closes them. A chunk is already allocated when its size is known, so it is charged without breaking,
     * and later requests trip instead.
     */
    private static class AccountingChunkedRestResponseBodyPart implements ChunkedRestResponseBodyPart {

        private final ChunkedRestResponseBodyPart delegate;
        private final ResponseLengthRecorder responseLengthRecorder;
        private final CircuitBreaker breaker;

        private AccountingChunkedRestResponseBodyPart(
            ChunkedRestResponseBodyPart delegate,
            ResponseLengthRecorder responseLengthRecorder,
            CircuitBreaker breaker
        ) {
            this.delegate = delegate;
            this.responseLengthRecorder = responseLengthRecorder;
            this.breaker = breaker;
        }

        @Override
        public boolean isPartComplete() {
            return delegate.isPartComplete();
        }

        @Override
        public boolean isLastPart() {
            return delegate.isLastPart();
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            delegate.getNextPart(
                listener.map(continuation -> new AccountingChunkedRestResponseBodyPart(continuation, responseLengthRecorder, breaker))
            );
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            final ReleasableBytesReference bytesReference = delegate.encodeChunk(sizeHint, recycler);
            final int length = bytesReference.length();
            responseLengthRecorder.addChunkLength(length);
            if (isPartComplete() && isLastPart()) {
                responseLengthRecorder.close();
            }
            // Charge last, so nothing can fail between the charge and the HTTP layer registering the release.
            if (length < MIN_CHARGED_BYTES) {
                return bytesReference;
            }
            breaker.addWithoutBreaking(length, ChildMemoryCircuitBreaker.CATEGORY_REST_RESPONSE);
            // Released with the chunk, when its last reference is closed.
            return new ReleasableBytesReference(
                bytesReference,
                Releasables.wrap(
                    bytesReference,
                    () -> breaker.addWithoutBreaking(-length, ChildMemoryCircuitBreaker.CATEGORY_REST_RESPONSE)
                )
            );
        }

        @Override
        public String getResponseContentTypeString() {
            return delegate.getResponseContentTypeString();
        }
    }

    private static CircuitBreaker inFlightRequestsBreaker(CircuitBreakerService circuitBreakerService) {
        // We always obtain a fresh breaker to reflect changes to the breaker configuration.
        return circuitBreakerService.getBreaker(CircuitBreaker.IN_FLIGHT_REQUESTS);
    }

    @ServerlessScope(Scope.PUBLIC)
    private static final class RestFavIconHandler implements RestHandler {
        @Override
        public void handleRequest(RestRequest request, RestChannel channel, NodeClient client) throws Exception {
            channel.sendResponse(new RestResponse(RestStatus.OK, "image/x-icon", FAVICON_RESPONSE));
        }
    }
}
