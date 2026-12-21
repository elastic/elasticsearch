/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManager;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.HttpHeaders;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.TestCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.ssl.SslConfiguration;
import org.elasticsearch.common.util.concurrent.UncategorizedExecutionException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ssl.SSLService;
import org.elasticsearch.xpack.core.ssl.SslSettingsLoader;
import org.elasticsearch.xpack.inference.external.request.HttpRequest;
import org.elasticsearch.xpack.inference.logging.ThrottlerManager;
import org.junit.After;
import org.junit.Before;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

import static org.elasticsearch.xpack.inference.Utils.inferenceUtilityExecutors;
import static org.elasticsearch.xpack.inference.Utils.mockClusterService;
import static org.elasticsearch.xpack.inference.Utils.mockClusterServiceEmpty;
import static org.elasticsearch.xpack.inference.external.http.HttpClientTests.createHttpPost;
import static org.elasticsearch.xpack.inference.services.elastic.ElasticInferenceServiceSettings.ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class HttpClientManagerTests extends ESTestCase {
    private static final TimeValue TIMEOUT = new TimeValue(30, TimeUnit.SECONDS);

    private final MockWebServer webServer = new MockWebServer();
    private ThreadPool threadPool;
    private Path sslResourceDir;

    @Before
    public void init() throws Exception {
        webServer.start();
        threadPool = createThreadPool(inferenceUtilityExecutors());
        sslResourceDir = createTempDir();
    }

    @After
    public void shutdown() {
        terminate(threadPool);
        webServer.close();
    }

    public void testSend_MockServerReceivesRequest() throws Exception {
        int responseCode = randomIntBetween(200, 203);
        String body = randomAlphaOfLengthBetween(2, 8096);
        webServer.enqueue(new MockResponse().setResponseCode(responseCode).setBody(body));

        String paramKey = randomAlphaOfLength(3);
        String paramValue = randomAlphaOfLength(3);
        var httpPost = createHttpPost(webServer.getPort(), paramKey, paramValue);

        var manager = HttpClientManager.create(
            Settings.EMPTY,
            threadPool,
            mockClusterServiceEmpty(),
            mock(ThrottlerManager.class),
            new TestCircuitBreaker()
        );
        try (var httpClient = manager.getHttpClient()) {
            httpClient.start();

            PlainActionFuture<HttpResult> listener = new PlainActionFuture<>();
            httpClient.send(httpPost, HttpClientContext.create(), listener);

            var result = listener.actionGet(TIMEOUT);

            assertThat(result.response().getCode(), equalTo(responseCode));
            assertThat(new String(result.body(), StandardCharsets.UTF_8), is(body));
            assertThat(webServer.requests(), hasSize(1));
            assertThat(webServer.requests().get(0).getUri().getPath(), equalTo(httpPost.httpRequest().getUri().getPath()));
            assertThat(webServer.requests().get(0).getUri().getQuery(), equalTo(paramKey + "=" + paramValue));
            assertThat(webServer.requests().get(0).getHeader(HttpHeaders.CONTENT_TYPE), equalTo(XContentType.JSON.mediaType()));
        }
    }

    /**
     * {@code xpack.inference.http.socket_timeout} must reach the pool's default {@code ConnectionConfig}. The pool exposes no
     * getter for it, so this asserts behaviorally: a server that accepts the connection and never responds must fail the
     * request with a {@link SocketTimeoutException} instead of hanging until the test times out.
     */
    public void testSocketTimeoutSetting_ReachesConnectionPool() throws Exception {
        try (var server = new HttpClientTests.RawHttpServer((socket, serverDone) -> {
            // accept and never respond; hold the socket open until the test finishes
            serverDone.await(TEST_REQUEST_TIMEOUT.seconds(), TimeUnit.SECONDS);
        })) {
            // 1s is the setting's minimum; short enough to keep the test fast, long enough to be unambiguous
            var settings = Settings.builder().put(HttpSettings.SOCKET_TIMEOUT.getKey(), TimeValue.timeValueSeconds(1)).build();
            var manager = HttpClientManager.create(
                settings,
                threadPool,
                mockClusterService(settings),
                mock(ThrottlerManager.class),
                new TestCircuitBreaker()
            );
            try (var httpClient = manager.getHttpClient()) {
                httpClient.start();

                PlainActionFuture<HttpResult> listener = new PlainActionFuture<>();
                httpClient.send(createHttpPost(server.port(), "a", "b"), HttpClientContext.create(), listener);

                var exception = expectThrows(UncategorizedExecutionException.class, () -> listener.actionGet(TEST_REQUEST_TIMEOUT));
                assertThat(exception.getCause().getCause(), instanceOf(SocketTimeoutException.class));
            }
        }
    }

    public void testCreateWithSslServiceSendsRequestOverHttps() throws Exception {
        try (var tlsServer = startTlsServer("server", false)) {
            var settings = eisSslSettings();
            if (randomBoolean()) {
                settings.put(ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX + "verification_mode", "full");
            }
            assertHttpsRequestSucceeds(tlsServer, settings);
        }
    }

    /**
     * The client does not send a {@code Content-Length} header over HTTP/2, which the 4.x client (HTTP/1.1 only) always sent for byte
     * array bodies. This runs a TLS server that prefers {@code h2} via ALPN and verifies the client still ends up on HTTP/1.1.
     */
    public void testCreateWithSslServiceDoesNotNegotiateHttp2() throws Exception {
        var serverSettings = Settings.builder()
            .put("ssl.certificate", sslResource("server", ".crt"))
            .put("ssl.key", sslResource("server", ".key"))
            .put("ssl.client_authentication", "none");
        var sslContext = SslSettingsLoader.load(serverSettings.build(), "ssl.", newEnvironment()).createSslContext();

        try (
            var serverSocket = (SSLServerSocket) sslContext.getServerSocketFactory()
                .createServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))
        ) {
            var sslParameters = serverSocket.getSSLParameters();
            sslParameters.setApplicationProtocols(new String[] { "h2", "http/1.1" });
            serverSocket.setSSLParameters(sslParameters);

            var negotiatedProtocol = new CompletableFuture<String>();
            threadPool.generic().execute(() -> {
                try (var socket = (SSLSocket) serverSocket.accept()) {
                    socket.startHandshake();
                    negotiatedProtocol.complete(socket.getApplicationProtocol());
                    // Only HTTP/1.1 is spoken here, so the response is only understood if the client did not pick h2
                    var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                    for (var line = reader.readLine(); line != null && line.isEmpty() == false; line = reader.readLine()) {
                        // consume the request head
                    }
                    socket.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.UTF_8));
                    socket.getOutputStream().flush();
                } catch (Exception e) {
                    negotiatedProtocol.completeExceptionally(e);
                }
            });

            var manager = createWithSslService(eisSslSettings());
            try (var httpClient = manager.getHttpClient()) {
                httpClient.start();

                var request = new HttpRequest(
                    SimpleRequestBuilder.get("https://127.0.0.1:" + serverSocket.getLocalPort() + "/").build(),
                    "inferenceEntityId"
                );
                PlainActionFuture<HttpResult> listener = new PlainActionFuture<>();
                httpClient.send(request, HttpClientContext.create(), listener);

                assertThat(listener.actionGet(TIMEOUT).response().getCode(), equalTo(200));
                assertThat(negotiatedProtocol.get(TIMEOUT.seconds(), TimeUnit.SECONDS), equalTo("http/1.1"));
            }
        }
    }

    public void testCreateWithSslServiceFailsHostnameVerification() throws Exception {
        try (var tlsServer = startTlsServer("server-no-san", false)) {
            var manager = createWithSslService(eisSslSettings());
            try (var httpClient = manager.getHttpClient()) {
                httpClient.start();

                PlainActionFuture<HttpResult> listener = new PlainActionFuture<>();
                httpClient.send(createHttpsGet(tlsServer), HttpClientContext.create(), listener);

                var exception = expectThrows(Exception.class, () -> listener.actionGet(TIMEOUT));
                var unverified = ExceptionsHelper.unwrap(exception, SSLPeerUnverifiedException.class);
                assertThat(unverified, notNullValue());
                assertThat(unverified.getMessage(), containsString("<" + tlsServer.getHostName() + ">"));
                assertThat(unverified.getMessage(), containsString("subject alternative names"));
                assertThat(tlsServer.requests(), hasSize(0));
            }
        }
    }

    public void testCreateWithSslServiceSkipsHostnameVerificationWithCertificateMode() throws Exception {
        try (var tlsServer = startTlsServer("server-no-san", false)) {
            assertHttpsRequestSucceeds(
                tlsServer,
                eisSslSettings().put(ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX + "verification_mode", "certificate")
            );
        }
    }

    public void testCreateWithSslServiceSendsClientCertificate() throws Exception {
        assumeFalse(
            "A bug in JDK 22 and earlier prevents the mock server from requiring certificates."
                + " See https://bugs.openjdk.org/browse/JDK-8326233",
            Runtime.version().feature() <= 22
        );
        try (var tlsServer = startTlsServer("server", true)) {
            assertHttpsRequestSucceeds(
                tlsServer,
                eisSslSettings().put(ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX + "certificate", sslResource("client", ".crt"))
                    .put(ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX + "key", sslResource("client", ".key"))
            );
        }
    }

    public void testStartsANewEvictor_WithNewEvictionInterval() {
        var threadPool = mock(ThreadPool.class);
        var manager = HttpClientManager.create(
            Settings.EMPTY,
            threadPool,
            mockClusterServiceEmpty(),
            mock(ThrottlerManager.class),
            new TestCircuitBreaker()
        );

        var evictionInterval = TimeValue.timeValueSeconds(1);
        manager.setEvictionInterval(evictionInterval);
        verify(threadPool).scheduleWithFixedDelay(any(Runnable.class), eq(evictionInterval), any());
    }

    public void test_DoesNotStartANewEvictor_WithNewEvictionMaxIdle() {
        var mockConnectionManager = mock(PoolingAsyncClientConnectionManager.class);

        Settings settings = Settings.builder()
            .put(HttpClientManager.CONNECTION_EVICTION_THREAD_INTERVAL_SETTING.getKey(), TimeValue.timeValueNanos(1))
            .build();
        var manager = new HttpClientManager(
            settings,
            mockConnectionManager,
            threadPool,
            mockClusterService(settings),
            mock(ThrottlerManager.class),
            new TestCircuitBreaker()
        );

        var evictionMaxIdle = TimeValue.timeValueSeconds(1);
        manager.setConnectionMaxIdle(evictionMaxIdle);

        assertFalse(manager.isEvictionThreadRunning());
    }

    public void testStart_DoesNothing_WhenAlreadyClosed() throws Exception {
        var manager = createManagerWithMockThreadPool(mock(ThreadPool.class));

        manager.close();
        manager.start();

        assertFalse(manager.isEvictionThreadRunning());
    }

    public void testClose_IsIdempotent() throws Exception {
        var manager = createManagerWithMockThreadPool(mock(ThreadPool.class));
        manager.start();

        manager.close();
        manager.close();

        assertFalse(manager.isEvictionThreadRunning());
    }

    public void testSetEvictionInterval_DoesNotStartANewEvictor_WhenAlreadyClosed() throws Exception {
        var threadPool = mock(ThreadPool.class);
        var manager = createManagerWithMockThreadPool(threadPool);

        manager.close();
        manager.setEvictionInterval(TimeValue.timeValueSeconds(1));

        verify(threadPool, never()).scheduleWithFixedDelay(any(Runnable.class), any(TimeValue.class), any());
        assertFalse(manager.isEvictionThreadRunning());
    }

    private static HttpClientManager createManagerWithMockThreadPool(ThreadPool threadPool) {
        return HttpClientManager.create(
            Settings.EMPTY,
            threadPool,
            mockClusterServiceEmpty(),
            mock(ThrottlerManager.class),
            new TestCircuitBreaker()
        );
    }

    private void assertHttpsRequestSucceeds(MockWebServer tlsServer, Settings.Builder sslSettings) throws Exception {
        String body = randomAlphaOfLengthBetween(2, 100);
        tlsServer.enqueue(new MockResponse().setResponseCode(200).setBody(body));

        var manager = createWithSslService(sslSettings);
        try (var httpClient = manager.getHttpClient()) {
            httpClient.start();

            PlainActionFuture<HttpResult> listener = new PlainActionFuture<>();
            httpClient.send(createHttpsGet(tlsServer), HttpClientContext.create(), listener);

            var result = listener.actionGet(TIMEOUT);
            assertThat(result.response().getCode(), equalTo(200));
            assertThat(new String(result.body(), StandardCharsets.UTF_8), is(body));
            assertThat(tlsServer.requests(), hasSize(1));
        }
    }

    private HttpClientManager createWithSslService(Settings.Builder sslSettings) {
        var sslService = new SSLService(newEnvironment(sslSettings.build()));
        return HttpClientManager.create(
            Settings.EMPTY,
            threadPool,
            mockClusterServiceEmpty(),
            mock(ThrottlerManager.class),
            sslService,
            TimeValue.timeValueSeconds(60),
            new TestCircuitBreaker()
        );
    }

    private Settings.Builder eisSslSettings() throws IOException {
        return Settings.builder()
            .putList(ELASTIC_INFERENCE_SERVICE_SSL_CONFIGURATION_PREFIX + "certificate_authorities", sslResource("ca", ".crt").toString());
    }

    private MockWebServer startTlsServer(String serverCert, boolean requireClientCert) throws Exception {
        var settings = Settings.builder()
            .put("ssl.certificate", sslResource(serverCert, ".crt"))
            .put("ssl.key", sslResource(serverCert, ".key"))
            .put("ssl.client_authentication", requireClientCert ? "required" : "none");
        if (requireClientCert) {
            settings.putList("ssl.certificate_authorities", sslResource("ca", ".crt").toString());
        }
        SslConfiguration sslConfiguration = SslSettingsLoader.load(settings.build(), "ssl.", newEnvironment());
        var tlsServer = new MockWebServer(sslConfiguration.createSslContext(), new MockWebServer.TlsConfig(sslConfiguration));
        // The test certificates only have SANs for 127.0.0.1 and localhost
        tlsServer.start(InetAddress.getByName("127.0.0.1"));
        return tlsServer;
    }

    /**
     * Copies the certificate files from the x-pack core test artifact, which is a jar on this classpath, to a temp dir.
     */
    private Path sslResource(String name, String extension) throws IOException {
        Path file = sslResourceDir.resolve(name + extension);
        if (Files.exists(file) == false) {
            try (
                var in = HttpClientManagerTests.class.getResourceAsStream(
                    "/org/elasticsearch/xpack/core/ssl/" + name + "/" + name + extension
                )
            ) {
                Files.copy(Objects.requireNonNull(in), file);
            }
        }
        return file;
    }

    private static HttpRequest createHttpsGet(MockWebServer tlsServer) {
        return new HttpRequest(
            SimpleRequestBuilder.get("https://" + tlsServer.getHostName() + ":" + tlsServer.getPort() + "/").build(),
            "inferenceEntityId"
        );
    }
}
