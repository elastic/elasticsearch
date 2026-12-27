/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.resolver.DefaultAddressResolverGroup;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.netty.resources.ConnectionProvider;
import reactor.netty.resources.LoopResources;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.ProxyOptions;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.policy.RequestRetryOptions;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.Build;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.repositories.azure.executors.TrampolineScheduler;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.netty4.NettyAllocator;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.repositories.azure.AzureRepositoryPlugin.NETTY_EVENT_LOOP_THREAD_POOL_NAME;
import static org.elasticsearch.repositories.azure.AzureRepositoryPlugin.REPOSITORY_THREAD_POOL_NAME;

class AzureClientProvider extends AbstractLifecycleComponent {
    private static final Logger logger = LogManager.getLogger(AzureClientProvider.class);

    private static final TimeValue DEFAULT_CONNECTION_TIMEOUT = TimeValue.timeValueSeconds(30);
    private static final TimeValue DEFAULT_MAX_CONNECTION_IDLE_TIME = TimeValue.timeValueSeconds(60);
    private static final int DEFAULT_MAX_CONNECTIONS = 50;
    private static final int PENDING_CONNECTION_QUEUE_SIZE = -1; // see ConnectionProvider.ConnectionPoolSpec.pendingAcquireMaxCount

    /**
     * Microsoft Azure partner attribution tokens, in the form {@code APN/1.0 <isv>/<version> <product>/<version>}, that are prepended to
     * the User-Agent header of every request sent to Azure Blob Storage. This lets Microsoft attribute the Azure Blob Storage usage that
     * Elasticsearch drives in a customer's Azure tenant to Elastic, as part of the Microsoft + Elastic partnership. The tokens must not
     * contain spaces, and the APN token must come first. Note that the Azure SDK's {@code ClientOptions#setApplicationId} cannot be used
     * for this since it truncates the application id to 24 characters.
     * <p>
     * The tokens are only added if {@link #PARTNER_ATTRIBUTION_ENABLED} is {@code true}, which is the default.
     */
    static final String APN_USER_AGENT_PREFIX = "APN/1.0 Elastic/1.0 Elasticsearch/" + Build.current().version();

    /**
     * Test-only system property to disable instance discovery for workload identity authentication in the Azure SDK.
     * This is necessary since otherwise the SDK will attempt to verify identities via a real host
     * (e.g. <a href="https://login.microsoft.com/">https://login.microsoft.com/</a>) for
     * workload identity authentication. This is incompatible with our test environment.
     */
    private static final boolean DISABLE_INSTANCE_DISCOVERY = System.getProperty(
        "tests.azure.credentials.disable_instance_discovery",
        "false"
    ).equals("true");

    static final Setting<Integer> EVENT_LOOP_THREAD_COUNT = Setting.intSetting(
        "repository.azure.http_client.event_loop_executor_thread_count",
        settings -> Integer.toString(Math.max(1, EsExecutors.allocatedProcessors(settings) / 4)),
        1,
        Integer.MAX_VALUE,
        Setting.Property.NodeScope
    );

    static final Setting<Integer> MAX_OPEN_CONNECTIONS = Setting.intSetting(
        "repository.azure.http_client.max_open_connections",
        DEFAULT_MAX_CONNECTIONS,
        1,
        Setting.Property.NodeScope
    );

    static final Setting<TimeValue> OPEN_CONNECTION_TIMEOUT = Setting.timeSetting(
        "repository.azure.http_client.connection_timeout",
        DEFAULT_CONNECTION_TIMEOUT,
        Setting.Property.NodeScope
    );

    static final Setting<TimeValue> MAX_IDLE_TIME = Setting.timeSetting(
        "repository.azure.http_client.connection_max_idle_time",
        DEFAULT_MAX_CONNECTION_IDLE_TIME,
        Setting.Property.NodeScope
    );

    /**
     * Whether to add the Microsoft partner attribution tokens ({@link #APN_USER_AGENT_PREFIX}) to the User-Agent header of requests sent to
     * Azure Blob Storage. Enabled by default; set to {@code false} to send only the Azure SDK's own user agent.
     */
    static final Setting<Boolean> PARTNER_ATTRIBUTION_ENABLED = Setting.boolSetting(
        "repository.azure.partner_attribution.enabled",
        true,
        Setting.Property.NodeScope
    );

    private final ThreadPool threadPool;
    private final String reactorExecutorName;
    private final EventLoopGroup eventLoopGroup;
    private final ByteBufAllocator byteBufAllocator;
    private final LoopResources nioLoopResources;
    private final int multipartUploadMaxConcurrency;
    private final boolean partnerAttributionEnabled;
    private volatile boolean closed = false;

    private final TimeValue openConnectionTimeout;
    private final TimeValue maxIdleTime;

    AzureClientProvider(
        ThreadPool threadPool,
        String reactorExecutorName,
        EventLoopGroup eventLoopGroup,
        TimeValue openConnectionTimeout,
        TimeValue maxIdleTime,
        ByteBufAllocator byteBufAllocator,
        int multipartUploadMaxConcurrency
    ) {
        this(
            threadPool,
            reactorExecutorName,
            eventLoopGroup,
            openConnectionTimeout,
            maxIdleTime,
            byteBufAllocator,
            multipartUploadMaxConcurrency,
            true
        );
    }

    AzureClientProvider(
        ThreadPool threadPool,
        String reactorExecutorName,
        EventLoopGroup eventLoopGroup,
        TimeValue openConnectionTimeout,
        TimeValue maxIdleTime,
        ByteBufAllocator byteBufAllocator,
        int multipartUploadMaxConcurrency,
        boolean partnerAttributionEnabled
    ) {
        this.partnerAttributionEnabled = partnerAttributionEnabled;
        this.threadPool = threadPool;
        this.reactorExecutorName = reactorExecutorName;
        this.eventLoopGroup = eventLoopGroup;
        this.openConnectionTimeout = openConnectionTimeout;
        this.maxIdleTime = maxIdleTime;
        this.byteBufAllocator = byteBufAllocator;
        // The underlying http client uses this as part of the connection pool key,
        // hence we need to use the same instance across all the client instances
        // to avoid creating multiple connection pools.
        this.nioLoopResources = useNative -> eventLoopGroup;
        this.multipartUploadMaxConcurrency = multipartUploadMaxConcurrency;
    }

    static int eventLoopThreadsFromSettings(Settings settings) {
        return EVENT_LOOP_THREAD_COUNT.get(settings);
    }

    // Used as key in the `connectionProvidersCache`. A client is identified by (`projectId`, `clientName`), but the key also includes
    // the `account` name because it is a reloadable `SecureSetting` and it determines the endpoint we connect to: since a
    // `ConnectionProvider` maintains a fixed connection pool per remote host, a client whose account changed must get a new pool.
    // The other reloadable settings (`key` and `sas_token`) are not part of the key because there is no reason to build a new connection
    // pool when they change.
    // All remaining settings are `NodeScope` and require a restart, which clears the cache anyway.
    record ConnectionProviderKey(ProjectId projectId, String clientName, String account) {
        ConnectionProviderKey {
            // see `getAllClientSettings` where `clusterStorageSettings` are returned when `projectId` is `null` or `ProjectId.DEFAULT`
            projectId = projectId == null ? ProjectId.DEFAULT : projectId;
        }

        // Returns the keys for the providers that we need to evict from the cache when the settings of a project change from
        // `previousSettings` to `currentSettings`.
        // If `currentSettings` is null, then all the keys from the `previousSettings` need to be evicted.
        static Set<ConnectionProviderKey> connectionProvidersToEvict(
            @Nullable ProjectId projectId,
            Map<String, AzureStorageSettings> previousSettings,
            @Nullable Map<String, AzureStorageSettings> currentSettings
        ) {
            final Set<AzureClientProvider.ConnectionProviderKey> toEvict = new HashSet<>();
            for (var entry : previousSettings.entrySet()) {
                final var clientName = entry.getKey();
                final var previousAccount = entry.getValue().getAccount();
                final var currentClientSettings = currentSettings == null ? null : currentSettings.get(clientName);
                if (currentClientSettings == null || !previousAccount.equals(currentClientSettings.getAccount())) {
                    toEvict.add(new AzureClientProvider.ConnectionProviderKey(projectId, clientName, previousAccount));
                }
            }
            return toEvict;
        }

    }

    // Cache that keeps connection providers that can be reused. The key of the cache includes all Azure settings
    // to prevent future reloadable `SecureSetting`s from breaking anything.
    private volatile Map<ConnectionProviderKey, AzureConnectionProviderReference> connectionProvidersCache = Collections.emptyMap();

    // visible for testing
    Map<ConnectionProviderKey, AzureConnectionProviderReference> getConnectionProvidersCache() {
        return connectionProvidersCache;
    }

    // The following listeners are used together in order to dispose all connection providers when we stop the provider (see `doStop`).
    private final PlainActionFuture<Void> allConnectionProvidersDisposed = new PlainActionFuture<>();
    private final RefCountingListener connectionProviderDisposals = new RefCountingListener(allConnectionProvidersDisposed);

    // Drop (i.e., decrement their ref count) connection providers from the cache. We only start the disposal of a connection provider
    // after the final reference is released (i.e., ref count is 0).
    void dropConnectionProviders(Set<ConnectionProviderKey> connectionProvidersToEvict) {
        if (connectionProvidersToEvict.isEmpty()) {
            return;
        }

        List<AzureConnectionProviderReference> refs;
        synchronized (this) {
            refs = connectionProvidersCache.entrySet()
                .stream()
                .filter(entry -> connectionProvidersToEvict.contains(entry.getKey()))
                .map(entry -> entry.getValue())
                .toList();

            // Note that we can remove from the cache for now but the reference is still alive as long as we haven't closed it (i.e., have
            // not called `closeInternal`).
            var newConnectionProvidersCache = new HashMap<>(connectionProvidersCache);
            for (ConnectionProviderKey key : connectionProvidersToEvict) {
                newConnectionProvidersCache.remove(key);
            }
            connectionProvidersCache = Map.copyOf(newConnectionProvidersCache);
        }

        IOUtils.closeWhileHandlingException(refs);
    }

    ConnectionProvider buildConnectionProvider(int maxConnections) {
        return ConnectionProvider.builder("azure-sdk-connection-pool")
            .maxConnections(maxConnections)
            .pendingAcquireMaxCount(PENDING_CONNECTION_QUEUE_SIZE) // This determines the max outstanding queued requests
            .pendingAcquireTimeout(Duration.ofMillis(openConnectionTimeout.millis()))
            .maxIdleTime(Duration.ofMillis(maxIdleTime.millis()))
            .build();
    }

    private AzureConnectionProviderReference acquireConnectionProvider(
        @Nullable ProjectId projectId,
        String clientName,
        AzureStorageSettings settings
    ) {
        if (closed) {
            throw new AlreadyClosedException("AzureClientProvider is already closed");
        }

        String account = settings.getAccount();
        ConnectionProviderKey key = new ConnectionProviderKey(projectId, clientName, account);

        final var connectionProviderRef = connectionProvidersCache.get(key);
        if (connectionProviderRef != null && connectionProviderRef.tryIncRef()) {
            return connectionProviderRef;
        }

        // left this logging outside the `synchronized` block intentionally and hence the "potentially" in the log message
        logger.info(
            "About to (potentially) create ConnectionProvider with {} maxConnections for projectId {} and clientName {}",
            settings.getMaxConnections(),
            projectId,
            clientName
        );
        synchronized (this) {
            if (closed) {
                throw new AlreadyClosedException("AzureClientProvider is already closed");
            }

            final var existing = connectionProvidersCache.get(key);
            if (existing != null && existing.tryIncRef()) {
                return existing;
            }

            final var newConnectionProviderRef = new AzureConnectionProviderReference(
                buildConnectionProvider(settings.getMaxConnections()),
                connectionProviderDisposals.acquire()
            );
            // `newConnectionProviderRef` starts with a reference count of 1 which corresponds to it being in the cache and is potentially
            // dropped during `dropConnectionProviders`. The second reference introduced below is for the client we're about to build, which
            // is dropped when we `close` the client.
            newConnectionProviderRef.mustIncRef();
            connectionProvidersCache = Maps.copyMapWithAddedEntry(connectionProvidersCache, key, newConnectionProviderRef);
            return newConnectionProviderRef;
        }
    }

    static AzureClientProvider create(ThreadPool threadPool, Settings settings) {
        final ExecutorService eventLoopExecutor = threadPool.executor(NETTY_EVENT_LOOP_THREAD_POOL_NAME);
        // Most of the code that needs special permissions (i.e. jackson serializers generation) is executed
        // in the event loop executor. That's the reason why we should provide an executor that allows the
        // execution of privileged code
        final EventLoopGroup eventLoopGroup = new NioEventLoopGroup(eventLoopThreadsFromSettings(settings), eventLoopExecutor);

        // Just to verify that this executor exists
        threadPool.executor(REPOSITORY_THREAD_POOL_NAME);
        return new AzureClientProvider(
            threadPool,
            REPOSITORY_THREAD_POOL_NAME,
            eventLoopGroup,
            OPEN_CONNECTION_TIMEOUT.get(settings),
            MAX_IDLE_TIME.get(settings),
            NettyAllocator.getAllocator(),
            threadPool.info(REPOSITORY_THREAD_POOL_NAME).getMax(),
            PARTNER_ATTRIBUTION_ENABLED.get(settings)
        );
    }

    AzureBlobServiceClient createClient(
        @Nullable ProjectId projectId,
        String clientName,
        AzureStorageSettings settings,
        LocationMode locationMode,
        RequestRetryOptions retryOptions,
        ProxyOptions proxyOptions,
        RequestMetricsHandler requestMetricsHandler,
        OperationPurpose purpose
    ) {
        if (closed) {
            throw new AlreadyClosedException("AzureClientProvider is already closed");
        }

        AzureConnectionProviderReference connectionProviderReference = acquireConnectionProvider(projectId, clientName, settings);
        // We release the reference if constructing the client fails, so that we don't leak the connection provider.
        Releasable toRelease = connectionProviderReference;

        try {
            reactor.netty.http.client.HttpClient nettyHttpClient = reactor.netty.http.client.HttpClient.create(
                connectionProviderReference.connectionProvider()
            );
            nettyHttpClient = nettyHttpClient.port(80)
                .wiretap(false)
                .resolver(DefaultAddressResolverGroup.INSTANCE)
                .runOn(nioLoopResources)
                .option(ChannelOption.ALLOCATOR, byteBufAllocator);

            final NettyAsyncHttpClientBuilder httpClientBuilder = new NettyAsyncHttpClientBuilder(nettyHttpClient).disableBufferCopy(true)
                .proxy(proxyOptions);
            if (settings.getReadTimeout().equals(TimeValue.MINUS_ONE) == false) {
                httpClientBuilder.readTimeout(Duration.ofMillis(settings.getReadTimeout().millis()));
            }
            if (settings.getWriteTimeout().equals(TimeValue.MINUS_ONE) == false) {
                httpClientBuilder.writeTimeout(Duration.ofMillis(settings.getWriteTimeout().millis()));
            }

            final String connectionString = settings.getConnectString();
            BlobServiceClientBuilder builder = new BlobServiceClientBuilder().connectionString(connectionString)
                .httpClient(httpClientBuilder.build())
                .retryOptions(retryOptions);

            if (settings.hasCredentials() == false) {
                final DefaultAzureCredentialBuilder credentialBuilder = new DefaultAzureCredentialBuilder().executorService(eventLoopGroup);
                if (DISABLE_INSTANCE_DISCOVERY) {
                    credentialBuilder.disableInstanceDiscovery();
                }
                builder.credential(credentialBuilder.build());
            }

            // Microsoft partner attribution: tag every request with the APN tokens, see APN_USER_AGENT_PREFIX
            if (partnerAttributionEnabled) {
                builder.addPolicy(PartnerAttributionPolicy.INSTANCE);
            }

            if (requestMetricsHandler != null) {
                builder.addPolicy(new RequestMetricsTracker(purpose, requestMetricsHandler));
                builder.addPolicy(RetryMetricsTracker.INSTANCE);
            }

            if (locationMode.isSecondary()) {
                String secondaryUri = settings.getStorageEndpoint().secondaryURI();
                if (secondaryUri == null) {
                    throw new IllegalArgumentException(
                        "Unable to configure an AzureClient using a secondary location without a secondary endpoint"
                    );
                }

                builder.endpoint(secondaryUri);
            }

            BlobServiceClient blobServiceClient = builder.buildClient();
            BlobServiceAsyncClient asyncClient = builder.buildAsyncClient();
            final var client = new AzureBlobServiceClient(
                blobServiceClient,
                asyncClient,
                settings.getMaxRetries(),
                byteBufAllocator,
                connectionProviderReference
            );
            toRelease = null;
            return client;
        } finally {
            Releasables.close(toRelease);
        }
    }

    @Override
    protected void doStart() {
        installSchedulersFactory(threadPool, reactorExecutorName);
    }

    /**
     * Makes every Reactor scheduler the Azure SDK asks for run on the {@code executorName} executor of {@code threadPool}, with the
     * per-worker ordering guarantees of Reactor's own schedulers (see {@link TrampolineScheduler}).
     */
    // package-private for testing
    static void installSchedulersFactory(ThreadPool threadPool, String executorName) {
        // The only way to configure the schedulers used by the SDK is to inject a new global factory. This is a bit ugly...
        // See https://github.com/Azure/azure-sdk-for-java/issues/17272 for a feature request to avoid this need.
        Schedulers.setFactory(new Schedulers.Factory() {
            @Override
            public Scheduler newParallel(int parallelism, ThreadFactory threadFactory) {
                return new TrampolineScheduler(threadPool, executorName);
            }

            @Override
            public Scheduler newBoundedElastic(int threadCap, int queuedTaskCap, ThreadFactory threadFactory, int ttlSeconds) {
                return new TrampolineScheduler(threadPool, executorName);
            }

            @Override
            public Scheduler newSingle(ThreadFactory threadFactory) {
                return new TrampolineScheduler(threadPool, executorName);
            }
        });
    }

    @Override
    protected void doStop() {
        closed = true;
        try {
            // We first close all the references that reside in the cache. However, there might still be clients using connection providers.
            // Eventually those clients would complete their `disposedListener` eventually completing the `allDisposed` future.
            final List<AzureConnectionProviderReference> refs;
            synchronized (this) {
                refs = List.copyOf(connectionProvidersCache.values());
                connectionProvidersCache = Map.of();
                // Note that because we first set `closed=true`, `connectionProvidersCache` cannot be re-populated.
            }

            IOUtils.closeWhileHandlingException(refs);
            connectionProviderDisposals.close();
            allConnectionProvidersDisposed.actionGet(TimeValue.timeValueSeconds(30));
        } catch (RuntimeException e) {
            logger.warn("Error disposing connection providers", e);
        } finally {
            // shut down the event loop after completing all disposals or timing out
            try {
                FutureUtils.get(eventLoopGroup.shutdownGracefully(), 5, TimeUnit.SECONDS);
            } catch (RuntimeException e) {
                logger.warn("Error shutting down event loop group", e);
            } finally {
                // Now everything is shut down, reset the factory to clear any cached schedulers
                Schedulers.resetFactory();
            }
        }
    }

    @Override
    protected void doClose() {}

    public int getMultipartUploadMaxConcurrency() {
        return multipartUploadMaxConcurrency;
    }

    static class RequestMetrics {
        private volatile long totalRequestTimeNanos = 0;
        private volatile int requestCount;
        private volatile int errorCount;
        private volatile int throttleCount;
        private volatile int statusCode;

        int getRequestCount() {
            return requestCount;
        }

        int getErrorCount() {
            return errorCount;
        }

        int getStatusCode() {
            return statusCode;
        }

        int getThrottleCount() {
            return throttleCount;
        }

        /**
         * Total time spent executing requests to complete operation in nanoseconds
         */
        long getTotalRequestTimeNanos() {
            return totalRequestTimeNanos;
        }

        @Override
        public String toString() {
            return "RequestMetrics{"
                + "totalRequestTimeNanos="
                + totalRequestTimeNanos
                + ", requestCount="
                + requestCount
                + ", errorCount="
                + errorCount
                + ", throttleCount="
                + throttleCount
                + ", statusCode="
                + statusCode
                + '}';
        }
    }

    /**
     * Returns {@code userAgent} with the {@link #APN_USER_AGENT_PREFIX} partner attribution tokens prepended.
     */
    // package-private for testing
    static String withPartnerAttribution(@Nullable String userAgent) {
        if (userAgent == null || userAgent.isEmpty()) {
            return APN_USER_AGENT_PREFIX;
        }
        return APN_USER_AGENT_PREFIX + " " + userAgent;
    }

    /**
     * Prepends the {@link #APN_USER_AGENT_PREFIX} to the User-Agent header that the Azure SDK's own {@code UserAgentPolicy} has already
     * set. It runs {@link HttpPipelinePosition#PER_RETRY} so that it is applied after that per-call policy. The SDK's retry policy sends
     * each attempt using a fresh copy of the original request (see {@code RequestRetryPolicy}), so this policy always sees an unmodified
     * header and the prefix is prepended exactly once per request, however many times it is retried.
     */
    private enum PartnerAttributionPolicy implements HttpPipelinePolicy {
        INSTANCE;

        @Override
        public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
            final var headers = context.getHttpRequest().getHeaders();
            headers.set(HttpHeaderName.USER_AGENT, withPartnerAttribution(headers.getValue(HttpHeaderName.USER_AGENT)));
            return next.process();
        }

        @Override
        public HttpPipelinePosition getPipelinePosition() {
            return HttpPipelinePosition.PER_RETRY;
        }
    }

    private enum RetryMetricsTracker implements HttpPipelinePolicy {
        INSTANCE;

        @Override
        public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
            if (requestIsPartOfABatch(context)) {
                // Batch deletes fire once for each of the constituent requests, and they have a null response. Ignore those, we'll track
                // metrics at the bulk level.
                return next.process();
            }
            Optional<Object> metricsData = context.getData(RequestMetricsTracker.ES_REQUEST_METRICS_CONTEXT_KEY);
            if (metricsData.isPresent() == false) {
                assert false : "No metrics object associated with request " + context.getHttpRequest();
                return next.process();
            }
            RequestMetrics metrics = (RequestMetrics) metricsData.get();
            logger.trace("Increasing request count by + 1");
            metrics.requestCount++;
            long requestStartTimeNanos = System.nanoTime();
            return next.process().doOnError(throwable -> {
                metrics.totalRequestTimeNanos += System.nanoTime() - requestStartTimeNanos;
                logger.debug("Detected error in RetryMetricsTracker", throwable);
                metrics.errorCount++;
            }).doOnSuccess(response -> {
                metrics.totalRequestTimeNanos += System.nanoTime() - requestStartTimeNanos;
                if (RestStatus.isSuccessful(response.getStatusCode()) == false) {
                    metrics.errorCount++;
                    // Azure always throttles with a 429 response, see
                    // https://learn.microsoft.com/en-us/azure/azure-resource-manager/management/request-limits-and-throttling#error-code
                    if (response.getStatusCode() == RestStatus.TOO_MANY_REQUESTS.getStatus()) {
                        metrics.throttleCount++;
                    }
                    logger.trace(
                        () -> format(
                            "Unsuccessful response [%s]: statusCode=[%s], errorCount=%d, throttleCount=%d",
                            response.getRequest().getHeaders().get(HttpHeaderName.X_MS_CLIENT_REQUEST_ID),
                            response.getStatusCode(),
                            metrics.errorCount,
                            metrics.throttleCount
                        )
                    );
                } else {
                    logger.trace(
                        () -> format(
                            "Successful response [%s]: statusCode=[%s]",
                            response.getRequest().getHeaders().get(HttpHeaderName.X_MS_CLIENT_REQUEST_ID),
                            response.getStatusCode()
                        )
                    );
                }
            });
        }

        @Override
        public HttpPipelinePosition getPipelinePosition() {
            return HttpPipelinePosition.PER_RETRY;
        }
    }

    private static final class RequestMetricsTracker implements HttpPipelinePolicy {
        private static final String ES_REQUEST_METRICS_CONTEXT_KEY = "_es_azure_repo_request_stats";
        private static final Logger logger = LogManager.getLogger(RequestMetricsTracker.class);
        private final OperationPurpose purpose;
        private final RequestMetricsHandler requestMetricsHandler;

        private RequestMetricsTracker(OperationPurpose purpose, RequestMetricsHandler requestMetricsHandler) {
            this.purpose = purpose;
            this.requestMetricsHandler = requestMetricsHandler;
        }

        @Override
        public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
            if (requestIsPartOfABatch(context)) {
                // Batch deletes fire once for each of the constituent requests, and they have a null response. Ignore those, we'll track
                // metrics at the bulk level.
                return next.process();
            }
            final RequestMetrics requestMetrics = new RequestMetrics();
            context.setData(ES_REQUEST_METRICS_CONTEXT_KEY, requestMetrics);
            return next.process().doOnSuccess((httpResponse) -> {
                requestMetrics.statusCode = httpResponse.getStatusCode();
                trackCompletedRequest(context.getHttpRequest(), requestMetrics);
            }).doOnError(throwable -> {
                logger.debug("Detected error in RequestMetricsTracker", throwable);
                trackCompletedRequest(context.getHttpRequest(), requestMetrics);
            });
        }

        private void trackCompletedRequest(HttpRequest httpRequest, RequestMetrics requestMetrics) {
            if (httpRequest.getHttpMethod() != null) {
                try {
                    requestMetricsHandler.requestCompleted(purpose, httpRequest, requestMetrics);
                } catch (Exception e) {
                    logger.warn("Unable to notify a successful request", e);
                }
            }
        }

        @Override
        public HttpPipelinePosition getPipelinePosition() {
            return HttpPipelinePosition.PER_CALL;
        }
    }

    private static boolean requestIsPartOfABatch(HttpPipelineCallContext context) {
        return context.getData("Batch-Operation-Info").isPresent();
    }

    /**
     * The {@link RequestMetricsTracker} calls this when a request completes
     */
    interface RequestMetricsHandler {

        void requestCompleted(OperationPurpose purpose, HttpRequest request, RequestMetrics metrics);
    }
}
