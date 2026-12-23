/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.BaseRestHandler;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.rest.Scope;
import org.elasticsearch.rest.ServerlessScope;
import org.elasticsearch.rest.action.RestCancellableNodeClient;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.telemetry.DirectClient;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.rest.RestRequest.Method.POST;
import static org.elasticsearch.xpack.esql.formatter.TextFormat.URL_PARAM_FORMAT;
import static org.elasticsearch.xpack.esql.formatter.TextFormat.URL_PARAM_HEADER;

/**
 * REST handler for {@code POST /_query/stream}: runs an ES|QL query and streams the result to the client as NDJSON
 * as it is produced, one row per line. See {@link EsqlStreamResponseListener} for the response shape.
 *
 * <p>The body is the same as for {@code POST /_query}, except that {@code columnar} is not supported, plus three fields
 * that only this API has: {@code max_rows} and {@code max_bytes}, which end the response early, and {@code store}, which
 * sets what is also kept in the stored results index:</p>
 * <ul>
 *   <li>{@code none}, the default: nothing is stored.</li>
 *   <li>{@code overflow}: only the pages that are not sent to the client immediately, such as the rows beyond a limit.</li>
 *   <li>{@code all}: every page.</li>
 * </ul>
 *
 * <p>When anything is stored, the first line of the response carries a {@code stream_id}. The stored modes need the
 * {@code esql_stream_results_stored} feature flag, which is on in snapshot builds; without it only {@code none} is accepted.
 * With the flag on, {@code overflow} and {@code all} are still rejected unless batch indexing is supported, which needs both:
 * the {@code indices.batch_indexing} cluster setting is enabled (it can only be enabled when the {@code batch_indexing} feature
 * flag is on), and every node in the cluster can receive pre-built batches. Enabling the setting helps only in the first case.
 * In the second, such as during a rolling upgrade, the request is accepted once all nodes support it.
 * {@code max_rows} must be a whole JSON number. {@code max_bytes} is either a whole JSON number, which is a count of bytes,
 * or a size string with a unit such as {@code "1mb"}. With {@code store} set to {@code none} the query runs only for as long
 * as the response is open: a disconnect cancels it, and so does a response that ends at a limit. With the other modes a
 * response that ends at a limit does not cancel the query, which goes on to store the remaining pages. With {@code all} a
 * disconnect does not cancel it either, so the client can read the rest of the result by its {@code stream_id}. With
 * {@code overflow} a disconnect before the response ends cancels the query, because the rows sent before it are not stored.
 * In both modes a disconnect cancels the query if the client never got the {@code stream_id} or if storing failed.</p>
 */
@ServerlessScope(Scope.PUBLIC)
public class RestEsqlStreamQueryAction extends BaseRestHandler {
    private static final Logger LOGGER = LogManager.getLogger(RestEsqlStreamQueryAction.class);

    static final String NDJSON_FORMAT_VALUE = "ndjson";
    static final String NDJSON_MEDIA_TYPE = "application/x-ndjson";
    static final String VND_NDJSON_MEDIA_TYPE = XContentType.VENDOR_APPLICATION_PREFIX + "x-ndjson";

    /**
     * Streaming is unreleased, so it is available on snapshot builds only. When this is false the handler is never
     * registered, which makes the endpoint indistinguishable from one that was never added.
     */
    public static final boolean ENABLED = Build.current().isSnapshot();

    /**
     * How long the stored results of a stream are kept when the request has no {@code keep_alive}.
     * It must not exceed {@link #STREAM_MAX_KEEP_ALIVE_SETTING}.
     */
    public static final Setting<TimeValue> STREAM_DEFAULT_KEEP_ALIVE_SETTING = Setting.timeSetting(
        "esql.stream.default_keep_alive",
        TimeValue.timeValueHours(1),
        TimeValue.timeValueMinutes(1),
        TimeValue.MAX_VALUE,
        new StreamKeepAliveValidator(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * The longest {@code keep_alive} a stream request may ask for. A request above it is rejected.
     * A negative value, the default, means no limit.
     */
    public static final Setting<TimeValue> STREAM_MAX_KEEP_ALIVE_SETTING = Setting.timeSetting(
        "esql.stream.max_keep_alive",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        TimeValue.MAX_VALUE,
        new StreamKeepAliveValidator(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private static class StreamKeepAliveValidator implements Setting.Validator<TimeValue> {
        @Override
        public void validate(TimeValue value) {}

        @Override
        public void validate(TimeValue value, Map<Setting<?>, Object> settings) {
            TimeValue defaultKeepAlive = (TimeValue) settings.get(STREAM_DEFAULT_KEEP_ALIVE_SETTING);
            TimeValue maxKeepAlive = (TimeValue) settings.get(STREAM_MAX_KEEP_ALIVE_SETTING);
            if (maxKeepAlive.millis() >= 0 && defaultKeepAlive.millis() > maxKeepAlive.millis()) {
                throw new IllegalArgumentException(
                    STREAM_DEFAULT_KEEP_ALIVE_SETTING.getKey()
                        + " ["
                        + defaultKeepAlive
                        + "] must not exceed "
                        + STREAM_MAX_KEEP_ALIVE_SETTING.getKey()
                        + " ["
                        + maxKeepAlive
                        + "]"
                );
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            return List.<Setting<?>>of(STREAM_DEFAULT_KEEP_ALIVE_SETTING, STREAM_MAX_KEEP_ALIVE_SETTING).iterator();
        }
    }

    private final EsqlCapabilities capabilities;

    private final BooleanSupplier batchIndexingSupported;

    private final EscfBulkService escfBulkService;

    private final CircuitBreaker breaker;

    private final ProjectResolver projectResolver;

    private volatile TimeValue defaultKeepAlive;
    private volatile TimeValue maxKeepAlive;

    private final StreamMetrics streamMetrics;

    public RestEsqlStreamQueryAction(
        EsqlCapabilities capabilities,
        BooleanSupplier batchIndexingSupported,
        EscfBulkService escfBulkService,
        CircuitBreaker breaker,
        ProjectResolver projectResolver,
        ClusterService clusterService,
        StreamMetrics streamMetrics
    ) {
        this.capabilities = capabilities;
        this.batchIndexingSupported = batchIndexingSupported;
        this.escfBulkService = escfBulkService;
        this.breaker = breaker;
        this.projectResolver = projectResolver;
        this.streamMetrics = streamMetrics;
        clusterService.getClusterSettings().initializeAndWatch(STREAM_DEFAULT_KEEP_ALIVE_SETTING, v -> defaultKeepAlive = v);
        clusterService.getClusterSettings().initializeAndWatch(STREAM_MAX_KEEP_ALIVE_SETTING, v -> maxKeepAlive = v);
    }

    @Override
    public String getName() {
        return "esql_stream_query";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(POST, "/_query/stream"));
    }

    @Override
    public Set<String> supportedCapabilities() {
        return capabilities.capabilities();
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        RequestXContent.ParsedStreamRequest parsed;
        try (XContentParser parser = request.contentOrSourceParamParser()) {
            parsed = RequestXContent.parseStream(parser);
        }
        StreamOptions.Store store = parsed.options().store();
        if (store != StreamOptions.Store.NONE && batchIndexingSupported.getAsBoolean() == false) {
            throw new IllegalArgumentException("[store] set to [" + store + "] requires batch indexing");
        }
        if (store == StreamOptions.Store.NONE && parsed.request().keepAlive() != null) {
            throw new IllegalArgumentException("[keep_alive] requires [store] to be [overflow] or [all]");
        }
        TimeValue keepAlive = resolveKeepAlive(parsed.request().keepAlive());
        return streamingChannelConsumer(
            parsed.request(),
            parsed.options(),
            keepAlive,
            request,
            client,
            escfBulkService,
            breaker,
            projectResolver,
            streamMetrics
        );
    }

    private TimeValue resolveKeepAlive(@Nullable TimeValue requested) {
        TimeValue resolved = requested != null ? requested : defaultKeepAlive;
        checkMaxKeepAlive(resolved, maxKeepAlive);
        return resolved;
    }

    public static void checkMaxKeepAlive(TimeValue keepAlive, TimeValue maxKeepAlive) {
        if (maxKeepAlive.millis() >= 0 && keepAlive.millis() > maxKeepAlive.millis()) {
            throw new IllegalArgumentException(
                "Keep alive for request (" + keepAlive + ") is too large. It must be less than or equal to (" + maxKeepAlive + ")."
            );
        }
    }

    static RestChannelConsumer streamingChannelConsumer(
        EsqlQueryRequest esqlRequest,
        StreamOptions options,
        TimeValue keepAlive,
        RestRequest request,
        NodeClient client,
        EscfBulkService escfBulkService,
        CircuitBreaker breaker,
        ProjectResolver projectResolver,
        StreamMetrics streamMetrics
    ) {
        if (esqlRequest.columnar()) {
            throw new IllegalArgumentException("[columnar] cannot be used with [POST /_query/stream]");
        }
        // format and header are read here, not in the channel consumer: BaseRestHandler rejects any parameter that
        // is still unconsumed once prepareRequest returns.
        validateFormat(request.param(URL_PARAM_FORMAT), request.header("Accept"));
        request.param(URL_PARAM_HEADER);

        esqlRequest.setDirectClient(DirectClient.of(request));
        final Boolean partialResults = request.paramAsBoolean("allow_partial_results", null);
        if (partialResults != null) {
            esqlRequest.allowPartialResults(partialResults);
        }
        LOGGER.debug("Beginning streaming execution of ESQL query.\nQuery string: [{}]", esqlRequest.queryDescription());

        return channel -> {
            EsqlStreamResponseListener restListener = new EsqlStreamResponseListener(
                channel,
                client.threadPool().getThreadContext(),
                client,
                projectResolver.getProjectId(),
                escfBulkService,
                breaker,
                options,
                keepAlive,
                streamMetrics
            );
            EsqlStreamQueryRequest streamRequest = new EsqlStreamQueryRequest(
                esqlRequest,
                restListener,
                request.paramAsBoolean(EsqlQueryResponse.DROP_NULL_COLUMNS_OPTION, false),
                options.store() == StreamOptions.Store.NONE
            );
            if (options.store() == StreamOptions.Store.NONE) {
                new RestCancellableNodeClient(client, request.getHttpChannel()).execute(
                    EsqlStreamQueryAction.INSTANCE,
                    streamRequest,
                    restListener
                );
            } else {
                client.execute(EsqlStreamQueryAction.INSTANCE, streamRequest, restListener);
            }
        };
    }

    /**
     * NDJSON is the only format for now. It is the default, so a request may leave out both the {@code format} parameter
     * and the {@code Accept} header, but it may not ask for anything else. The REST API compatibility form of NDJSON
     * ({@code application/vnd.elasticsearch+x-ndjson;compatible-with=N}) is accepted too; the framework has already
     * validated the version by the time this runs. Quality values are honored: the most specific media range that covers
     * NDJSON decides, and {@code q=0} on it means NDJSON is not acceptable.
     */
    static void validateFormat(String format, String accept) {
        validateFormat("POST /_query/stream", format, accept);
    }

    static void validateFormat(String endpoint, String format, String accept) {
        if (format != null && NDJSON_FORMAT_VALUE.equalsIgnoreCase(format) == false) {
            throw new IllegalArgumentException(
                "[format] must be [" + NDJSON_FORMAT_VALUE + "] for [" + endpoint + "], got [" + format + "]"
            );
        }
        if (accept == null || accept.isBlank()) {
            return;
        }
        int bestSpecificity = -1;
        double bestQuality = 0;
        for (String mediaRange : accept.split(",")) {
            String[] parts = mediaRange.split(";");
            int specificity = ndjsonSpecificity(parts[0].trim().toLowerCase(Locale.ROOT));
            if (specificity < 0) {
                continue;
            }
            double quality = parseQuality(parts, mediaRange);
            if (specificity > bestSpecificity) {
                bestSpecificity = specificity;
                bestQuality = quality;
            } else if (specificity == bestSpecificity) {
                bestQuality = Math.max(bestQuality, quality);
            }
        }
        if (bestSpecificity < 0 || bestQuality <= 0) {
            throw new IllegalArgumentException(
                "[Accept] must allow [" + NDJSON_MEDIA_TYPE + "] for [" + endpoint + "], got [" + accept + "]"
            );
        }
    }

    /**
     * How specifically a media range names NDJSON: 2 for an exact NDJSON type, 1 for {@code application/*},
     * 0 for {@code *}{@code /*}, and -1 if the range does not cover NDJSON.
     */
    private static int ndjsonSpecificity(String mediaType) {
        if (mediaType.equals(NDJSON_MEDIA_TYPE) || mediaType.equals(VND_NDJSON_MEDIA_TYPE)) {
            return 2;
        }
        if (mediaType.equals("application/*")) {
            return 1;
        }
        if (mediaType.equals("*/*")) {
            return 0;
        }
        return -1;
    }

    /** Reads the {@code q} parameter of a media range (parts[0] is the media type); defaults to 1. */
    private static double parseQuality(String[] parts, String mediaRange) {
        for (int i = 1; i < parts.length; i++) {
            String[] keyValue = parts[i].split("=", 2);
            if (keyValue.length == 2 && keyValue[0].trim().equalsIgnoreCase("q")) {
                double quality;
                try {
                    quality = Double.parseDouble(keyValue[1].trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("[Accept] has an invalid quality value in [" + mediaRange.trim() + "]");
                }
                if (Double.isNaN(quality) || quality < 0 || quality > 1) {
                    throw new IllegalArgumentException("[Accept] has an invalid quality value in [" + mediaRange.trim() + "]");
                }
                return quality;
            }
        }
        return 1.0;
    }

    @Override
    protected Set<String> responseParams() {
        return Set.of(URL_PARAM_FORMAT, URL_PARAM_HEADER, EsqlQueryResponse.DROP_NULL_COLUMNS_OPTION);
    }
}
