/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestProducer;
import org.apache.hc.client5.http.async.methods.SimpleResponseConsumer;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManager;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.Message;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactive.ReactiveResponseConsumer;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.util.Timeout;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.inference.external.request.HttpRequest;
import org.elasticsearch.xpack.inference.logging.ThrottlerManager;
import org.reactivestreams.Publisher;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.inference.InferencePlugin.INFERENCE_RESPONSE_THREAD_POOL_NAME;

/**
 * Provides a wrapper around a {@link CloseableHttpAsyncClient} to move the responses to a separate thread for processing.
 */
public class HttpClient implements Closeable {
    private static final Logger logger = LogManager.getLogger(HttpClient.class);

    private final CloseableHttpAsyncClient client;
    private final ThreadPool threadPool;
    private final HttpSettings settings;
    private final ThrottlerManager throttlerManager;
    private final CircuitBreaker circuitBreaker;

    public static HttpClient create(
        HttpSettings settings,
        ThreadPool threadPool,
        PoolingAsyncClientConnectionManager connectionManager,
        ThrottlerManager throttlerManager,
        CircuitBreaker circuitBreaker
    ) {
        var client = createAsyncClient(Objects.requireNonNull(connectionManager), settings);

        return new HttpClient(settings, client, threadPool, throttlerManager, circuitBreaker);
    }

    private static CloseableHttpAsyncClient createAsyncClient(
        PoolingAsyncClientConnectionManager connectionManager,
        HttpSettings settings
    ) {
        var clientBuilder = HttpAsyncClients.custom()
            .setConnectionManager(connectionManager)
            .setIOReactorConfig(IOReactorConfig.custom().setSoKeepAlive(true).build());
        maybeDecorateWithProxy(settings, clientBuilder);
        // The apache client will be shared across all connections because it can be expensive to create it
        // so we don't want to support cookies to avoid accidental authentication for unauthorized users
        clientBuilder.disableCookieManagement();

        /*
          RequestExecutorService is designed around requests queuing until the connection pool can lease a connection, matching
          the 4.x client's unbounded lease wait. The 5.x default request config would instead fail a queued request with a
          non-retryable DeadlineTimeoutException after 3 minutes, so the lease timeout is explicitly disabled.
         */
        clientBuilder.setDefaultRequestConfig(RequestConfig.custom().setConnectionRequestTimeout(Timeout.DISABLED).build());

        /*
          TODO When we implement multi-project we should ensure this is ok. A cluster will be authenticated to EIS because it is one mTLS
          cert per cluster. So I think we're ok to not need to track the connection state per request. We will need to pass a header
          that contains the project id and organization so EIS can determine if the project is authorized or not.

          See https://stackoverflow.com/questions/13034998/httpclient-is-not-re-using-my-connections-keeps-creating-new-ones for a good
            explanation of why we disable connection state.

          The relevant part is copied below:
          SSL connections established by your applications are likely stateful. That is, the server requested the client to
          authenticate with a private certificate, making them security context specific. HttpClient detects that and prevents
          those connections from being leased to a caller with a different security context. Effectively HttpClient is playing safe
          by forcing a new connection for each request rather than risking leasing persistent SSL connection to the wrong user.
         */
        clientBuilder.disableConnectionState();

        /*
          Retries are owned by RetryingHttpSender, which is bounded by the inference timeout and lets each service's response
          handler decide what is retryable. The 5.x default retry strategy (absent in the 4.x client) would instead retry 429 and
          503 responses itself after sleeping for the server's Retry-After, with no upper bound. The response would never reach ES,
          the request would be re-sent after the caller had given up, and the pooled connection would stay leased for the whole
          sleep, starving other requests to the same host.
         */
        clientBuilder.disableAutomaticRetries();

        /*
          By default, if a keep-alive header is not returned by the server then the connection will be kept alive
          indefinitely. In this situation the default keep alive strategy will return -1. Since we use a connection eviction thread,
          connections that are idle past the max idle time will be closed when the eviction thread executes. If that functionality proves
          not to be sufficient we can add a keep-alive strategy to the builder below.
         */
        return clientBuilder.build();
    }

    private static void maybeDecorateWithProxy(HttpSettings settings, HttpAsyncClientBuilder clientBuilder) {
        var proxySettings = settings.proxy();
        if (proxySettings != null) {
            clientBuilder.setProxy(proxySettings.toHttpHost());
        }
    }

    // Default for testing
    HttpClient(
        HttpSettings settings,
        CloseableHttpAsyncClient asyncClient,
        ThreadPool threadPool,
        ThrottlerManager throttlerManager,
        CircuitBreaker circuitBreaker
    ) {
        this.settings = Objects.requireNonNull(settings);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.client = Objects.requireNonNull(asyncClient);
        this.throttlerManager = Objects.requireNonNull(throttlerManager);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
    }

    public void start() {
        client.start();
    }

    /**
     * Sends the request asynchronously.
     * <p>
     * The serialized request body is accounted against the inference circuit breaker from the moment the request is handed to the
     * client until the exchange finishes (successfully, with a failure or cancelled). If the breaker trips the request is not sent and
     * the listener is failed with an {@link EsRejectedExecutionException}.
     *
     * @return an action aborting the exchange. Aborting removes a request still waiting for a pooled connection from the pool's
     * pending queue, or tears down an exchange that is already in flight (the connection is then discarded instead of reused).
     * It is a no-op once the exchange has completed.
     */
    public Runnable send(HttpRequest request, HttpClientContext context, ActionListener<HttpResult> listener) {
        var requestBodyBytes = request.httpRequest().getBodyBytes();
        var releaseRequestBytes = reserveBytes(requestBodyBytes == null ? 0L : requestBodyBytes.length, request, "request body", listener);
        if (releaseRequestBytes == null) {
            return () -> {};
        }

        try {
            var exchange = client.execute(
                SimpleRequestProducer.create(request.httpRequest()),
                SimpleResponseConsumer.create(),
                context,
                new FutureCallback<>() {
                    @Override
                    public void completed(SimpleHttpResponse response) {
                        releaseRequestBytes.close();
                        respondUsingResponseThread(response, request, listener);
                    }

                    @Override
                    public void failed(Exception ex) {
                        releaseRequestBytes.close();
                        failRequestUsingResponseThread(request, ex, listener);
                    }

                    @Override
                    public void cancelled() {
                        releaseRequestBytes.close();
                        cancelRequestUsingResponseThread(request, listener);
                    }
                }
            );
            return () -> FutureUtils.cancel(exchange);
        } catch (Exception e) {
            releaseRequestBytes.close();
            throw e;
        }
    }

    /**
     * Accounts {@code bytes} against the circuit breaker.
     *
     * @return a releasable that gives the bytes back (idempotent), or {@code null} if the breaker tripped, in which case the
     * listener has been failed and nothing was reserved.
     */
    private Releasable reserveBytes(long bytes, HttpRequest request, String what, ActionListener<?> listener) {
        try {
            circuitBreaker.addEstimateBytesAndMaybeBreak(bytes, request.inferenceEntityId());
        } catch (CircuitBreakingException e) {
            listener.onFailure(
                new EsRejectedExecutionException(
                    format(
                        "Failed to process the %s for inference id [%s] because too many inference requests are in-flight",
                        what,
                        request.inferenceEntityId()
                    ),
                    false
                )
            );
            return null;
        }
        return Releasables.releaseOnce(() -> circuitBreaker.addWithoutBreaking(-bytes));
    }

    private void failRequestUsingResponseThread(HttpRequest request, Exception ex, ActionListener<?> listener) {
        throttlerManager.warn(logger, format("Request from inference entity id [%s] failed", request.inferenceEntityId()), ex);
        failUsingResponseThread(getException(ex), listener);
    }

    private void cancelRequestUsingResponseThread(HttpRequest request, ActionListener<?> listener) {
        failUsingResponseThread(
            new CancellationException(format("Request from inference entity id [%s] was cancelled", request.inferenceEntityId())),
            listener
        );
    }

    /**
     * The non-streaming consumer has already buffered the whole body when this is called, so the breaker cannot prevent that
     * allocation. Accounting for it here still makes the response visible to every other request's admission check while it is
     * being parsed, and fails this request instead of parsing it when the node is already over the limit.
     */
    private void respondUsingResponseThread(SimpleHttpResponse response, HttpRequest request, ActionListener<HttpResult> listener) {
        threadPool.executor(INFERENCE_RESPONSE_THREAD_POOL_NAME).execute(() -> {
            var responseBodyBytes = response.getBodyBytes();
            var releaseResponseBytes = reserveBytes(
                responseBodyBytes == null ? 0L : responseBodyBytes.length,
                request,
                "response",
                listener
            );
            if (releaseResponseBytes == null) {
                return;
            }

            // onResponse parses the body synchronously, so the bytes can be released once it returns
            try (releaseResponseBytes) {
                listener.onResponse(HttpResult.create(settings.getMaxResponseSize(), response));
            } catch (Exception e) {
                throttlerManager.warn(
                    logger,
                    format("Failed to create http result from inference entity id [%s]", request.inferenceEntityId()),
                    e
                );
                listener.onFailure(e);
            }
        });
    }

    private void failUsingResponseThread(Exception exception, ActionListener<?> listener) {
        threadPool.executor(INFERENCE_RESPONSE_THREAD_POOL_NAME).execute(() -> listener.onFailure(exception));
    }

    private static Exception getException(Exception e) {
        if (e instanceof CancellationException cancellationException) {
            return createNotRunningException(cancellationException);
        }

        return e;
    }

    private static IllegalStateException createNotRunningException(Exception exception) {
        // If the http client isn't running, it is either not started yet, in which case we have a bug somewhere because
        // it should always be started as part of the inference plugin startup, or it is stopped meaning the node is shutting down.
        // If we're shutting down, the user should retry the request, and hopefully it'll hit a node that isn't shutting down.
        return new IllegalStateException("Http client is not running, please retry the request", exception);
    }

    /**
     * Sends the request asynchronously and streams the response body.
     *
     * @return an action aborting the exchange, see {@link #send(HttpRequest, HttpClientContext, ActionListener)}. It is the same
     * action the streamed body uses when its subscriber abandons it.
     */
    public Runnable stream(HttpRequest request, HttpClientContext context, ActionListener<StreamingHttpResult> listener) {
        var notifyOnceListener = ActionListener.notifyOnce(listener);

        /*
          Subscription#cancel() would only actually cancel when the next chunk arrives.
          Cancelling the execute() future does cancel it directly (important for idle connections). FutureUtils.cancel does not
          interrupt (mayInterruptIfRunning=false), which is sufficient: the async client has no thread blocked on the exchange,
          and the future's cancellable tears the exchange down and releases the leased connection regardless of the flag.

          Race: the reactive consumer's completed() callback fires as soon as the response head is parsed, which can happen
          before client.execute() returns and exchange is assigned. An abort that lands in that window calls
          FutureUtils.cancel(null), which silently no-ops, leaving the lease held until the socket timeout. The fix uses a
          second abortRequested flag: abortExchange writes it before reading exchange, while stream() writes exchange before
          reading abortRequested, so at least one side observes the other (Dekker ordering over two volatile atomics). The
          re-check after exchange.set() closes the gap.
         */
        var exchange = new AtomicReference<Future<Void>>();
        var abortRequested = new AtomicBoolean(false);
        Runnable abortExchange = () -> {
            abortRequested.set(true);
            FutureUtils.cancel(exchange.get());
        };

        // The callback fires as soon as the response head arrives; the body is streamed through the message's publisher afterwards,
        // with backpressure and cancellation handled by the reactive consumer at the channel level. The publisher accounts buffered
        // chunks against the inference circuit breaker and aborts the exchange if the stream is abandoned.
        var reactiveConsumer = new ReactiveResponseConsumer(new FutureCallback<>() {
            @Override
            public void completed(Message<HttpResponse, Publisher<ByteBuffer>> message) {
                threadPool.executor(INFERENCE_RESPONSE_THREAD_POOL_NAME)
                    .execute(
                        () -> notifyOnceListener.onResponse(
                            new StreamingHttpResult(
                                message.getHead(),
                                new ByteArrayFlowPublisher(
                                    message.getBody(),
                                    threadPool,
                                    circuitBreaker,
                                    request.inferenceEntityId(),
                                    abortExchange
                                )
                            )
                        )
                    );
            }

            @Override
            public void failed(Exception ex) {
                // Only reachable before the response head arrives; BasicFuture.failed returns false once completed,
                // so this callback cannot fire after completed() has already delivered the head.
                if (abortRequested.get()) {
                    // Aborting an exchange that is still waiting for a pooled connection surfaces here as an InterruptedIOException,
                    // report it as the cancellation it is instead of warning about a failed request
                    cancelRequestUsingResponseThread(request, notifyOnceListener);
                } else {
                    failRequestUsingResponseThread(request, ex, notifyOnceListener);
                }
            }

            @Override
            public void cancelled() {
                cancelRequestUsingResponseThread(request, notifyOnceListener);
            }
        });

        var exchangeFuture = client.execute(
            SimpleRequestProducer.create(request.httpRequest()),
            reactiveConsumer,
            context,
            new FutureCallback<>() {
                @Override
                public void completed(Void response) {
                    // the body publisher delivers the terminal signal to the subscriber
                }

                @Override
                public void failed(Exception ex) {
                    // Reachable before the response head arrived (e.g. connection failures) and mid-body when the socket timeout
                    // fires; after the head arrived the notify-once listener drops this call and the failure reaches the body
                    // publisher instead. This is the one hook guaranteed to fire regardless of subscription state, and the client
                    // discards the pooled endpoint before invoking it, so the connection is reclaimed even if nobody subscribed.
                    failUsingResponseThread(getException(ex), notifyOnceListener);
                }

                @Override
                public void cancelled() {
                    cancelRequestUsingResponseThread(request, notifyOnceListener);
                }
            }
        );
        exchange.set(exchangeFuture);
        // Close the abort race: if abortExchange ran before exchange was assigned it saw null and its cancel was a no-op.
        // At least one of these two reads observes the other's write (Dekker; see comment above), so this re-check is sufficient.
        if (abortRequested.get()) {
            FutureUtils.cancel(exchangeFuture);
        }
        return abortExchange;
    }

    @Override
    public void close() throws IOException {
        client.close(CloseMode.GRACEFUL);
    }
}
