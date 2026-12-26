/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import com.google.api.client.http.apache.v5.Apache5HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageRetryStrategy;

import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.client5.http.HttpHostConnectException;
import org.apache.hc.client5.http.HttpRoute;
import org.apache.hc.client5.http.classic.ExecChain;
import org.apache.hc.client5.http.classic.ExecRuntime;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.concurrent.CancellableDependency;
import org.apache.hc.core5.function.Supplier;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.Method;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.hc.core5.http.message.BasicClassicHttpRequest;
import org.apache.hc.core5.http.message.BasicClassicHttpResponse;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.protocol.HttpContext;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import javax.net.ssl.SSLException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

@SuppressForbidden(reason = "use a http server")
public class GoogleCloudStorageClientBuilderTests extends ESTestCase {
    public void testClientConstruction() throws Exception {
        testClientConstruction(true);
    }

    public void testLegacyClientConstruction() throws Exception {
        testClientConstruction(false);
    }

    private void testClientConstruction(boolean useApacheClient) throws Exception {
        final String clientName = randomAlphaOfLength(randomIntBetween(1, 10)).toLowerCase(Locale.ROOT);
        final TimeValue connectTimeValue = randomTimeout();
        final TimeValue readTimeValue = randomTimeout();
        final String applicationName = randomAlphaOfLength(randomIntBetween(1, 10)).toLowerCase(Locale.ROOT);
        final String endpoint = randomFrom("http://", "https://")
            + randomFrom("www.elastic.co", "www.googleapis.com", "localhost/api", "google.com/oauth")
            + ":"
            + randomIntBetween(1, 65535);
        final String projectIdName = randomAlphaOfLength(randomIntBetween(1, 10)).toLowerCase(Locale.ROOT);
        final int maxRetries = randomIntBetween(0, 10);
        final Settings settings = Settings.builder()
            .put(
                GoogleCloudStorageClientSettings.CONNECT_TIMEOUT_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                connectTimeValue.getStringRep()
            )
            .put(
                GoogleCloudStorageClientSettings.READ_TIMEOUT_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                readTimeValue.getStringRep()
            )
            .put(
                GoogleCloudStorageClientSettings.APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                applicationName
            )
            .put(GoogleCloudStorageClientSettings.ENDPOINT_SETTING.getConcreteSettingForNamespace(clientName).getKey(), endpoint)
            .put(GoogleCloudStorageClientSettings.PROJECT_ID_SETTING.getConcreteSettingForNamespace(clientName).getKey(), projectIdName)
            .put(GoogleCloudStorageClientSettings.PROXY_TYPE_SETTING.getConcreteSettingForNamespace(clientName).getKey(), "HTTP")
            .put(GoogleCloudStorageClientSettings.PROXY_HOST_SETTING.getConcreteSettingForNamespace(clientName).getKey(), "192.168.52.15")
            .put(GoogleCloudStorageClientSettings.PROXY_PORT_SETTING.getConcreteSettingForNamespace(clientName).getKey(), 8080)
            .put(GoogleCloudStorageClientSettings.MAX_RETRIES_SETTING.getConcreteSettingForNamespace(clientName).getKey(), maxRetries)
            .build();

        var clientSettings = GoogleCloudStorageClientSettings.load(settings).get(clientName);
        assertSettingDeprecationsAndWarnings(
            new Setting<?>[] { GoogleCloudStorageClientSettings.APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName) }
        );

        var builder = new GoogleCloudStorageClientBuilder();

        var transport = builder.createHttpTransport(clientSettings, useApacheClient);
        if (useApacheClient) {
            assertThat(transport, instanceOf(Apache5HttpTransport.class));
        } else {
            assertThat(transport, instanceOf(NetHttpTransport.class));
        }

        var storage = builder.createClient(transport, clientSettings, new GcsRepositoryStatsCollector());

        assertThat(storage.getOptions().getApplicationName(), Matchers.containsString(applicationName));
        assertThat(storage.getOptions().getHost(), Matchers.is(endpoint));
        assertThat(storage.getOptions().getProjectId(), Matchers.is(projectIdName));
        assertThat(storage.getOptions().getTransportOptions(), Matchers.instanceOf(HttpTransportOptions.class));
        assertThat(storage.getOptions().getRetrySettings().getMaxAttempts(), equalTo(maxRetries + 1));
        assertThat(
            ((HttpTransportOptions) storage.getOptions().getTransportOptions()).getConnectTimeout(),
            Matchers.is(GoogleCloudStorageClientBuilder.toTimeout(connectTimeValue))
        );
        assertThat(
            ((HttpTransportOptions) storage.getOptions().getTransportOptions()).getReadTimeout(),
            Matchers.is(GoogleCloudStorageClientBuilder.toTimeout(readTimeValue))
        );

        transport.shutdown();
    }

    public void testRefreshCredentialsAccessTokenWithProxy() throws Exception {
        final String clientName = randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        final SetOnce<String> tokenRequestLine = new SetOnce<>();
        final var proxyServer = new MockHttpProxyServer() {
            @Override
            public void handle(HttpRequest request, HttpResponse response, HttpContext context) {
                tokenRequestLine.set(request.getRequestLine().toString());
                String body = """
                    {
                        "access_token": "proxy_access_token",
                        "token_type": "bearer",
                        "expires_in": 3600
                    }
                    """;
                response.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));
            }
        };
        try (proxyServer) {
            final MockSecureSettings secureSettings = new MockSecureSettings();
            secureSettings.setFile(
                GoogleCloudStorageClientSettings.CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                GoogleCloudStorageTestUtilities.serviceAccountFileContent(
                    "project_" + clientName,
                    "http://oauth2.googleapis.com/oauth2/token"
                )
            );
            final Settings settings = Settings.builder()
                .setSecureSettings(secureSettings)
                .put(GoogleCloudStorageClientSettings.PROXY_TYPE_SETTING.getConcreteSettingForNamespace(clientName).getKey(), "HTTP")
                .put(
                    GoogleCloudStorageClientSettings.PROXY_HOST_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                    proxyServer.getHost()
                )
                .put(
                    GoogleCloudStorageClientSettings.PROXY_PORT_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
                    proxyServer.getPort()
                )
                .build();
            final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
            try (
                var clientsManager = new GoogleCloudStorageClientsManager(
                    clusterService,
                    new GoogleCloudStorageClientBuilder(),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    TestProjectResolvers.DEFAULT_PROJECT_ONLY.supportsMultipleProjects()
                )
            ) {
                clientsManager.refreshAndClearCacheForClusterClients(GoogleCloudStorageClientSettings.load(settings));
                try (
                    var clientRef = clientsManager.client(
                        projectIdForClusterClient(),
                        clientName,
                        "repo",
                        new GcsRepositoryStatsCollector()
                    )
                ) {
                    final var credentials = (ServiceAccountCredentials) clientRef.storage().getOptions().getCredentials();
                    assertEquals("proxy_access_token", credentials.refreshAccessToken().getTokenValue());
                    assertEquals("POST http://oauth2.googleapis.com/oauth2/token HTTP/1.1", tokenRequestLine.get());
                }
            }
        }
    }

    public void testRetryStrategyRetriesHttpClientTransportFailures() {
        final GoogleCloudStorageClientBuilder clientBuilder = new GoogleCloudStorageClientBuilder();
        final var handler = clientBuilder.getRetryStrategy().getIdempotentHandler();
        // reported as the JDK socket exception types the SDK itself retries
        assertTrue(handler.shouldRetry(new ConnectTimeoutException("Connect to storage.googleapis.com timed out"), null));
        assertTrue(handler.shouldRetry(new HttpHostConnectException("Connect to storage.googleapis.com failed"), null));
        // HttpClient specific types marked retryable in our code
        assertTrue(handler.shouldRetry(new NoHttpResponseException("The target server failed to respond"), null));
        assertTrue(handler.shouldRetry(new ConnectionClosedException("Premature end of Content-Length delimited message body"), null));
        assertTrue(handler.shouldRetry(new ConnectionRequestTimeoutException("Timeout deadline: 20000 MILLISECONDS"), null));
        assertTrue(
            handler.shouldRetry(
                new StorageException(0, "Unknown Error", null, new NoHttpResponseException("The target server failed to respond")),
                null
            )
        );
        assertFalse(handler.shouldRetry(new IOException(randomAlphaOfLength(10)), null));

        assertTrue(GoogleCloudStorageClientBuilder.isRetryableHttpClientException(new NoHttpResponseException("failed to respond")));
        assertTrue(
            GoogleCloudStorageClientBuilder.isRetryableHttpClientException(
                StorageException.translate(new ConnectionClosedException("Premature end of chunk coded message body"))
            )
        );
        assertFalse(GoogleCloudStorageClientBuilder.isRetryableHttpClientException(new SocketTimeoutException("Read timed out")));
    }

    public void testRetryStrategyRetriesTlsHandshakeFailures() {
        final var clientBuilder = new GoogleCloudStorageClientBuilder();
        final var handler = clientBuilder.getRetryStrategy().getIdempotentHandler();
        assertTrue(handler.shouldRetry(new SSLException("(internal_error) Unhandled exception"), null));
        assertTrue(handler.shouldRetry(new RuntimeException(new SSLException("(internal_error) Unhandled exception")), null));
        assertTrue(handler.shouldRetry(new SocketException("Connection reset"), null));
        assertFalse(handler.shouldRetry(new IllegalArgumentException("not a transport failure"), null));
    }

    public void testRetryStrategyRetriesReadTimeouts() {
        final var clientBuilder = new GoogleCloudStorageClientBuilder();
        final var handler = clientBuilder.getRetryStrategy().getIdempotentHandler();
        assertTrue(handler.shouldRetry(new SocketTimeoutException("Read timed out"), null));
        assertTrue(handler.shouldRetry(resumableUploadReadTimeout(), null));
        assertFalse(handler.shouldRetry(new IOException(randomAlphaOfLength(10)), null));
    }

    /// The SDK's default strategy retries read timeouts wrapped by the resumable upload path.
    /// ES pins the legacy strategy, so this pins parity with the default and fails if an SDK bump changes the classification.
    public void testRetryStrategyMatchesSdkDefaultForReadTimeouts() {
        final var clientBuilder = new GoogleCloudStorageClientBuilder();
        final StorageException e = resumableUploadReadTimeout();
        assertTrue(StorageRetryStrategy.getDefaultStorageRetryStrategy().getIdempotentHandler().shouldRetry(e, null));
        assertTrue(clientBuilder.getRetryStrategy().getIdempotentHandler().shouldRetry(e, null));
    }

    public void testToTimeout() {
        assertEquals(-1, GoogleCloudStorageClientBuilder.toTimeout(null).intValue());
        assertEquals(-1, GoogleCloudStorageClientBuilder.toTimeout(TimeValue.ZERO).intValue());
        assertEquals(0, GoogleCloudStorageClientBuilder.toTimeout(TimeValue.MINUS_ONE).intValue());
    }

    public void testGetDefaultProjectIdViaProxy() throws Exception {
        String proxyProjectId = randomAlphaOfLength(16);
        var proxyServer = new MockHttpProxyServer() {
            @Override
            public void handle(HttpRequest request, HttpResponse response, HttpContext context) {
                assertEquals(
                    "GET http://metadata.google.internal/computeMetadata/v1/project/project-id HTTP/1.1",
                    request.getRequestLine().toString()
                );
                response.setEntity(new StringEntity(proxyProjectId, ContentType.TEXT_PLAIN));
            }
        };
        try (proxyServer) {
            var proxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress(InetAddress.getLoopbackAddress(), proxyServer.getPort()));
            assertEquals(proxyProjectId, GoogleCloudStorageClientBuilder.getDefaultProjectId(proxy));
        }
    }

    public void testIsMediaDownload() {
        var nonGet = new BasicClassicHttpRequest(Method.POST, "https://storage.googleapis.com/storage/v1/b/bucket/o/object?alt=media");
        assertFalse(GoogleCloudStorageClientBuilder.isMediaDownload(nonGet));

        var emptyQuery = new BasicClassicHttpRequest(Method.GET, "https://storage.googleapis.com/storage/v1/b/bucket/o/object?");
        assertFalse(GoogleCloudStorageClientBuilder.isMediaDownload(emptyQuery));

        var beginningAltMedia = new BasicClassicHttpRequest(
            Method.GET,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/object?alt=media"
        );
        assertTrue(GoogleCloudStorageClientBuilder.isMediaDownload(beginningAltMedia));

        var middleAltMedia = new BasicClassicHttpRequest(
            Method.GET,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/object?hello=world&alt=media&goodbye=world"
        );
        assertTrue(GoogleCloudStorageClientBuilder.isMediaDownload(middleAltMedia));

        var endAltMedia = new BasicClassicHttpRequest(
            Method.GET,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/object?hello=world&goodbye=world&alt=media"
        );
        assertTrue(GoogleCloudStorageClientBuilder.isMediaDownload(endAltMedia));

        var altJson = new BasicClassicHttpRequest(Method.GET, "https://storage.googleapis.com/storage/v1/b/bucket/o/object?alt=json");
        assertFalse(GoogleCloudStorageClientBuilder.isMediaDownload(altJson));

        var fakeAltMedia = new BasicClassicHttpRequest(
            Method.GET,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/object?fakealt=media"
        );
        assertFalse(GoogleCloudStorageClientBuilder.isMediaDownload(fakeAltMedia));

        var fakeAltMedia2 = new BasicClassicHttpRequest(
            Method.GET,
            "https://storage.googleapis.com/storage/v1/b/bucket/o/object?alt=mediaa"
        );
        assertFalse(GoogleCloudStorageClientBuilder.isMediaDownload(fakeAltMedia2));
    }

    public void testGetResponseLengthFromContentRange() {
        int totalObjectSize = randomIntBetween(100, 10000);
        assertEquals(100, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 0-99/" + totalObjectSize));

        long start = randomLongBetween(1, Long.MAX_VALUE - 1);
        long end = randomLongBetween(start, Long.MAX_VALUE);
        assertEquals(
            end - start + 1,
            GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes " + start + "-" + end + "/" + Long.MAX_VALUE)
        );

        assertEquals(1192, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 42-1233/*"));

        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("hey"));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes */" + totalObjectSize));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 99/" + totalObjectSize));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes /" + totalObjectSize));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes bb-cc/" + totalObjectSize));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 100-99/1000"));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes -5-99/1000"));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 10--5/1000"));
        assertEquals(-1, GoogleCloudStorageClientBuilder.getResponseLengthFromContentRange("bytes 0-9223372036854775807/*"));
    }

    public void testDiscardConnectionOnIncompleteResponseHandler() throws HttpException, IOException {
        var sut = new GoogleCloudStorageClientBuilder.DiscardConnectionOnIncompleteResponseHandler();
        var execRuntime = new RecordingExecRuntime();
        var scope = new ExecChain.Scope(
            "exchangeId",
            new HttpRoute(new HttpHost("localhost", 2020)),
            new BasicClassicHttpRequest(Method.GET, "/path"),
            execRuntime,
            new HttpClientContext()
        );

        var mediaRequest = new BasicClassicHttpRequest(Method.GET, "/path?alt=media");
        var normalResponse = new BasicClassicHttpResponse(HttpStatus.SC_OK);
        normalResponse.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithNoEntity = sut.execute(mediaRequest, scope, new DummyExecChain(new BasicClassicHttpResponse(HttpStatus.SC_OK)));
        assertNull(resultWithNoEntity.getEntity());

        var nonMediaRequest = new BasicClassicHttpRequest(Method.GET, "path");
        var resultWithNonMediaRequest = sut.execute(nonMediaRequest, scope, new DummyExecChain(normalResponse));
        assertTrue(resultWithNonMediaRequest.getEntity() instanceof org.apache.hc.core5.http.io.entity.StringEntity);

        var failedResponse = new BasicClassicHttpResponse(HttpStatus.SC_BAD_REQUEST);
        failedResponse.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithFailedResponse = sut.execute(mediaRequest, scope, new DummyExecChain(failedResponse));
        assertTrue(resultWithFailedResponse.getEntity() instanceof org.apache.hc.core5.http.io.entity.StringEntity);

        var resultWithOkResponse = sut.execute(mediaRequest, scope, new DummyExecChain(normalResponse));
        assertTrue(resultWithOkResponse.getEntity() instanceof GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity);

        var normalPartialResponse = new BasicClassicHttpResponse(HttpStatus.SC_PARTIAL_CONTENT);
        normalPartialResponse.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithPartialResponse = sut.execute(mediaRequest, scope, new DummyExecChain(normalPartialResponse));
        assertTrue(resultWithPartialResponse.getEntity() instanceof GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity);
    }

    public void testDiscardConnectionOnIncompleteResponseHandlerLengthCalculation() throws HttpException, IOException {
        var sut = new GoogleCloudStorageClientBuilder.DiscardConnectionOnIncompleteResponseHandler();
        var execRuntime = new RecordingExecRuntime();
        var scope = new ExecChain.Scope(
            "exchangeId",
            new HttpRoute(new HttpHost("localhost", 2020)),
            new BasicClassicHttpRequest(Method.GET, "/path"),
            execRuntime,
            new HttpClientContext()
        );

        var mediaRequest = new BasicClassicHttpRequest(Method.GET, "/path?alt=media");

        var partialResponse = new BasicClassicHttpResponse(HttpStatus.SC_PARTIAL_CONTENT);
        partialResponse.setHeader(HttpHeaders.CONTENT_RANGE, "bytes 0-9/100");
        partialResponse.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithPartialResponse = sut.execute(mediaRequest, scope, new DummyExecChain(partialResponse));
        assertTrue(resultWithPartialResponse.getEntity() instanceof GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity);
        // For partial content we should look at Content-Range.
        assertEquals(10, ((AbortOnIncompleteResponseInputStream) resultWithPartialResponse.getEntity().getContent()).length());

        var partialResponseNoContentRange = new BasicClassicHttpResponse(HttpStatus.SC_PARTIAL_CONTENT);
        partialResponseNoContentRange.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithPartialResponseNoContentRange = sut.execute(mediaRequest, scope, new DummyExecChain(partialResponseNoContentRange));
        assertTrue(
            resultWithPartialResponseNoContentRange.getEntity() instanceof GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity
        );
        // Fall back to content length if Content-Range doesn't exist.
        // We trust content length implementations from Apache to be correct.
        assertEquals(5, ((AbortOnIncompleteResponseInputStream) resultWithPartialResponseNoContentRange.getEntity().getContent()).length());

        var okResponse = new BasicClassicHttpResponse(HttpStatus.SC_OK);
        okResponse.setHeader(HttpHeaders.CONTENT_RANGE, "bytes 0-9/100");
        okResponse.setEntity(new org.apache.hc.core5.http.io.entity.StringEntity("hello"));

        var resultWithOkResponse = sut.execute(mediaRequest, scope, new DummyExecChain(okResponse));
        assertTrue(resultWithOkResponse.getEntity() instanceof GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity);
        // We don't use Content-Range since it should only be returned for partial content.
        assertEquals(5, ((AbortOnIncompleteResponseInputStream) resultWithOkResponse.getEntity().getContent()).length());
    }

    private static class DummyExecChain implements ExecChain {
        private final ClassicHttpResponse response;

        private DummyExecChain(ClassicHttpResponse response) {
            this.response = response;
        }

        @Override
        public ClassicHttpResponse proceed(ClassicHttpRequest request, Scope scope) throws IOException, HttpException {
            return response;
        }
    }

    public void testDiscardOnIncompleteResponseEntity() throws IOException {
        var entity = new TestHttpEntity();
        var execRuntime = new RecordingExecRuntime();

        var zeroLength = new GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity(entity, 0, execRuntime);
        zeroLength.close();
        assertEquals(1, entity.closed);
        assertEquals(0, execRuntime.discardedEndpoints);

        var unreadEntityNonZeroLength = new GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity(entity, 5, execRuntime);
        unreadEntityNonZeroLength.close();
        assertEquals(1, entity.closed);
        assertEquals(1, execRuntime.discardedEndpoints);

        entity.content = new ByteArrayInputStream(new byte[10]);
        var fullyConsumedContent = new GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity(entity, 5, execRuntime);
        fullyConsumedContent.getContent().readAllBytes();
        fullyConsumedContent.close();
        assertEquals(2, entity.closed);
        assertEquals(1, execRuntime.discardedEndpoints);

        entity.content = new ByteArrayInputStream(new byte[10]);
        var incompleteContent = new GoogleCloudStorageClientBuilder.DiscardOnIncompleteResponseEntity(entity, 5, execRuntime);
        incompleteContent.getContent().read();
        incompleteContent.close();
        assertEquals(2, entity.closed);
        assertEquals(2, execRuntime.discardedEndpoints);
    }

    private static class TestHttpEntity implements HttpEntity {
        InputStream content = null;
        long closed = 0;

        @Override
        public boolean isRepeatable() {
            return false;
        }

        @Override
        public InputStream getContent() throws UnsupportedOperationException {
            return content;
        }

        @Override
        public void writeTo(OutputStream outStream) throws IOException {

        }

        @Override
        public boolean isStreaming() {
            return false;
        }

        @Override
        public Supplier<List<? extends Header>> getTrailers() {
            return null;
        }

        @Override
        public void close() throws IOException {
            closed++;
        }

        @Override
        public long getContentLength() {
            return 0;
        }

        @Override
        public String getContentType() {
            return "";
        }

        @Override
        public String getContentEncoding() {
            return "";
        }

        @Override
        public boolean isChunked() {
            return false;
        }

        @Override
        public Set<String> getTrailerNames() {
            return Set.of();
        }
    }

    private static class RecordingExecRuntime implements ExecRuntime {
        long discardedEndpoints = 0;

        @Override
        public boolean isExecutionAborted() {
            return false;
        }

        @Override
        public boolean isEndpointAcquired() {
            return false;
        }

        @Override
        public void acquireEndpoint(String id, HttpRoute route, Object state, HttpClientContext context) {

        }

        @Override
        public void releaseEndpoint() {

        }

        @Override
        public void discardEndpoint() {
            discardedEndpoints++;
        }

        @Override
        public boolean isEndpointConnected() {
            return false;
        }

        @Override
        public void disconnectEndpoint() throws IOException {

        }

        @Override
        public void connectEndpoint(HttpClientContext context) throws IOException {

        }

        @Override
        public void upgradeTls(HttpClientContext context) throws IOException {

        }

        @Override
        public ClassicHttpResponse execute(String id, ClassicHttpRequest request, HttpClientContext context) {
            return null;
        }

        @Override
        public boolean isConnectionReusable() {
            return false;
        }

        @Override
        public void markConnectionReusable(Object state, org.apache.hc.core5.util.TimeValue validityTime) {

        }

        @Override
        public void markConnectionNonReusable() {

        }

        @Override
        public ExecRuntime fork(CancellableDependency cancellableAware) {
            return null;
        }
    }

    /// Shape produced by `JsonResumableSessionPutTask` when a chunk PUT throws an `IOException`
    /// (`UploadFailureScenario.SCENARIO_0`): code 0, no reason, `SocketTimeoutException` cause.
    private static StorageException resumableUploadReadTimeout() {
        return new StorageException(0, "Unknown Error", null, new SocketTimeoutException("Read timed out"));
    }

    private static TimeValue randomTimeout() {
        return rarely() ? randomBoolean() ? TimeValue.MINUS_ONE : TimeValue.ZERO : TimeValue.timeValueNanos(randomIntBetween(1, 2000000));
    }

    private ProjectId projectIdForClusterClient() {
        return randomBoolean() ? ProjectId.DEFAULT : null;
    }
}
