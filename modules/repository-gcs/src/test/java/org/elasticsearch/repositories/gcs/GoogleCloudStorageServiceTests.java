/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.apache.v5.Apache5HttpTransport;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageRetryStrategy;

import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.client5.http.HttpHostConnectException;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.protocol.HttpContext;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Locale;
import java.util.UUID;

import javax.net.ssl.SSLException;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SuppressForbidden(reason = "use a http server")
public class GoogleCloudStorageServiceTests extends ESTestCase {

    public void testClientInitializer() throws Exception {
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
        SetOnce<Proxy> proxy = new SetOnce<>();
        final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        final GoogleCloudStorageService service = new GoogleCloudStorageService(clusterService, TestProjectResolvers.DEFAULT_PROJECT_ONLY) {
            @Override
            void notifyProxyIsSet(Proxy p) {
                proxy.set(p);
            }
        };
        service.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings));
        var statsCollector = new GcsRepositoryStatsCollector();
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> service.client(projectIdForClusterClient(), "another_client", "repo", statsCollector)
        );
        assertThat(e.getMessage(), Matchers.startsWith("Unknown client name"));
        assertSettingDeprecationsAndWarnings(
            new Setting<?>[] { GoogleCloudStorageClientSettings.APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName) }
        );
        try (var clientRef = service.client(projectIdForClusterClient(), clientName, "repo", statsCollector)) {
            final var storage = clientRef.storage();
            assertThat(storage.getOptions().getApplicationName(), Matchers.containsString(applicationName));
            assertThat(storage.getOptions().getHost(), Matchers.is(endpoint));
            assertThat(storage.getOptions().getProjectId(), Matchers.is(projectIdName));
            assertThat(storage.getOptions().getTransportOptions(), Matchers.instanceOf(HttpTransportOptions.class));
            assertThat(storage.getOptions().getRetrySettings().getMaxAttempts(), equalTo(maxRetries + 1));
            assertThat(
                ((HttpTransportOptions) storage.getOptions().getTransportOptions()).getConnectTimeout(),
                Matchers.is(GoogleCloudStorageService.toTimeout(connectTimeValue))
            );
            assertThat(
                ((HttpTransportOptions) storage.getOptions().getTransportOptions()).getReadTimeout(),
                Matchers.is(GoogleCloudStorageService.toTimeout(readTimeValue))
            );
            final HttpTransport transport = ((HttpTransportOptions) storage.getOptions().getTransportOptions()).getHttpTransportFactory()
                .create();
            assertThat(transport, instanceOf(Apache5HttpTransport.class));
            assertThat(proxy.get().toString(), equalTo("HTTP @ /192.168.52.15:8080"));
        }
    }

    /**
     * Access token refreshes of service account credentials go through the client's transport and therefore through the
     * configured proxy, as they did when the credentials carried their own proxy-aware transport.
     */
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
                serviceAccountFileContent("project_" + clientName, "http://oauth2.googleapis.com/oauth2/token")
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
            final GoogleCloudStorageService service = new GoogleCloudStorageService(
                clusterService,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY
            );
            service.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings));
            try (var clientRef = service.client(projectIdForClusterClient(), clientName, "repo", new GcsRepositoryStatsCollector())) {
                final var credentials = (ServiceAccountCredentials) clientRef.storage().getOptions().getCredentials();
                assertEquals("proxy_access_token", credentials.refreshAccessToken().getTokenValue());
                assertEquals("POST http://oauth2.googleapis.com/oauth2/token HTTP/1.1", tokenRequestLine.get());
            }
        }
    }

    public void testRetryStrategyRetriesHttpClientTransportFailures() {
        final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        final GoogleCloudStorageService service = new GoogleCloudStorageService(clusterService, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        final var handler = service.getRetryStrategy().getIdempotentHandler();
        // reported as the JDK socket exception types the SDK already classifies as retryable
        assertTrue(handler.shouldRetry(new ConnectTimeoutException("Connect to storage.googleapis.com timed out"), null));
        assertTrue(handler.shouldRetry(new HttpHostConnectException("Connect to storage.googleapis.com failed"), null));
        // HttpClient specific types, also when translated by the SDK into a StorageException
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

        assertTrue(GoogleCloudStorageService.isRetryableHttpClientException(new NoHttpResponseException("failed to respond")));
        assertTrue(
            GoogleCloudStorageService.isRetryableHttpClientException(
                StorageException.translate(new ConnectionClosedException("Premature end of chunk coded message body"))
            )
        );
        assertFalse(GoogleCloudStorageService.isRetryableHttpClientException(new SocketTimeoutException("Read timed out")));
    }

    private static TimeValue randomTimeout() {
        return rarely() ? randomBoolean() ? TimeValue.MINUS_ONE : TimeValue.ZERO : TimeValue.timeValueNanos(randomIntBetween(1, 2000000));
    }

    public void testRetryStrategyRetriesTlsHandshakeFailures() {
        final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        final GoogleCloudStorageService service = new GoogleCloudStorageService(clusterService, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        final var handler = service.getRetryStrategy().getIdempotentHandler();
        assertTrue(handler.shouldRetry(new SSLException("(internal_error) Unhandled exception"), null));
        assertTrue(handler.shouldRetry(new RuntimeException(new SSLException("(internal_error) Unhandled exception")), null));
        assertTrue(handler.shouldRetry(new SocketException("Connection reset"), null));
        assertFalse(handler.shouldRetry(new IllegalArgumentException("not a transport failure"), null));
    }

    public void testRetryStrategyRetriesReadTimeouts() {
        final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        final GoogleCloudStorageService service = new GoogleCloudStorageService(clusterService, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        final var handler = service.getRetryStrategy().getIdempotentHandler();
        assertTrue(handler.shouldRetry(new SocketTimeoutException("Read timed out"), null));
        assertTrue(handler.shouldRetry(resumableUploadReadTimeout(), null));
        assertFalse(handler.shouldRetry(new IOException(randomAlphaOfLength(10)), null));
    }

    /// The SDK's default strategy retries read timeouts wrapped by the resumable upload path.
    /// ES pins the legacy strategy, so this pins parity with the default and fails if an SDK bump changes the classification.
    public void testRetryStrategyMatchesSdkDefaultForReadTimeouts() {
        final var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        final GoogleCloudStorageService service = new GoogleCloudStorageService(clusterService, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        final StorageException e = resumableUploadReadTimeout();
        assertTrue(StorageRetryStrategy.getDefaultStorageRetryStrategy().getIdempotentHandler().shouldRetry(e, null));
        assertTrue(service.getRetryStrategy().getIdempotentHandler().shouldRetry(e, null));
    }

    /// Shape produced by `JsonResumableSessionPutTask` when a chunk PUT throws an `IOException`
    /// (`UploadFailureScenario.SCENARIO_0`): code 0, no reason, `SocketTimeoutException` cause.
    private static StorageException resumableUploadReadTimeout() {
        return new StorageException(0, "Unknown Error", null, new SocketTimeoutException("Read timed out"));
    }

    public void testReinitClientSettings() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs11"));
        secureSettings1.setFile("gcs.client.gcs2.credentials_file", serviceAccountFileContent("project_gcs12"));
        final Settings settings1 = Settings.builder().setSecureSettings(secureSettings1).build();
        final MockSecureSettings secureSettings2 = new MockSecureSettings();
        secureSettings2.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs21"));
        secureSettings2.setFile("gcs.client.gcs3.credentials_file", serviceAccountFileContent("project_gcs23"));
        final Settings settings2 = Settings.builder().setSecureSettings(secureSettings2).build();
        final var pluginServices = mock(Plugin.PluginServices.class);
        when(pluginServices.clusterService()).thenReturn(
            ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool())
        );
        when(pluginServices.projectResolver()).thenReturn(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        try (GoogleCloudStoragePlugin plugin = new GoogleCloudStoragePlugin(settings1)) {
            plugin.createComponents(pluginServices);
            final GoogleCloudStorageService storageService = plugin.storageService.get();
            var statsCollector = new GcsRepositoryStatsCollector();
            final var client11 = storageService.client(projectIdForClusterClient(), "gcs1", "repo1", statsCollector);
            assertThat(client11.storage().getOptions().getProjectId(), equalTo("project_gcs11"));
            final var client12 = storageService.client(projectIdForClusterClient(), "gcs2", "repo2", statsCollector);
            assertThat(client12.storage().getOptions().getProjectId(), equalTo("project_gcs12"));
            // client 3 is missing
            final IllegalArgumentException e1 = expectThrows(
                IllegalArgumentException.class,
                () -> storageService.client(projectIdForClusterClient(), "gcs3", "repo3", statsCollector)
            );
            assertThat(e1.getMessage(), containsString("Unknown client name [gcs3]."));
            // update client settings
            plugin.reload(settings2);
            // old client 1 not changed
            assertThat(client11.storage().getOptions().getProjectId(), equalTo("project_gcs11"));
            // new client 1 is changed
            final var client21 = storageService.client(projectIdForClusterClient(), "gcs1", "repo1", statsCollector);
            assertThat(client21.storage().getOptions().getProjectId(), equalTo("project_gcs21"));
            // old client 2 not changed
            assertThat(client12.storage().getOptions().getProjectId(), equalTo("project_gcs12"));
            // new client2 is gone
            final IllegalArgumentException e2 = expectThrows(
                IllegalArgumentException.class,
                () -> storageService.client(projectIdForClusterClient(), "gcs2", "repo2", statsCollector)
            );
            assertThat(e2.getMessage(), containsString("Unknown client name [gcs2]."));
            // client 3 emerged
            final var client23 = storageService.client(projectIdForClusterClient(), "gcs3", "repo3", statsCollector);
            assertThat(client23.storage().getOptions().getProjectId(), equalTo("project_gcs23"));

            IOUtils.close(client11, client12, client21, client23);
        }
    }

    public void testClientsAreNotSharedAcrossRepositories() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("test_project"));
        final Settings settings = Settings.builder().setSecureSettings(secureSettings1).build();
        final var pluginServices = mock(Plugin.PluginServices.class);
        when(pluginServices.clusterService()).thenReturn(
            ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool())
        );
        when(pluginServices.projectResolver()).thenReturn(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        try (GoogleCloudStoragePlugin plugin = new GoogleCloudStoragePlugin(settings)) {
            plugin.createComponents(pluginServices);
            final GoogleCloudStorageService storageService = plugin.storageService.get();

            final StorageReference repo1Client = storageService.client(
                projectIdForClusterClient(),
                "gcs1",
                "repo1",
                new GcsRepositoryStatsCollector()
            );
            final StorageReference repo2Client = storageService.client(
                projectIdForClusterClient(),
                "gcs1",
                "repo2",
                new GcsRepositoryStatsCollector()
            );
            final StorageReference repo1ClientSecondInstance = storageService.client(
                projectIdForClusterClient(),
                "gcs1",
                "repo1",
                new GcsRepositoryStatsCollector()
            );

            assertNotSame(repo1Client.storage(), repo2Client.storage());
            assertSame(repo1Client.storage(), repo1ClientSecondInstance.storage());
        }
    }

    private byte[] serviceAccountFileContent(String projectId) throws Exception {
        return serviceAccountFileContent(projectId, null);
    }

    private byte[] serviceAccountFileContent(String projectId, @Nullable String tokenUri) throws Exception {
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final String encodedKey = Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded());
        final XContentBuilder serviceAccountBuilder = jsonBuilder().startObject()
            .field("type", "service_account")
            .field("project_id", projectId)
            .field("private_key_id", UUID.randomUUID().toString())
            .field("private_key", "-----BEGIN PRIVATE KEY-----\n" + encodedKey + "\n-----END PRIVATE KEY-----\n")
            .field("client_email", "integration_test@appspot.gserviceaccount.com")
            .field("client_id", "client_id");
        if (tokenUri != null) {
            serviceAccountBuilder.field("token_uri", tokenUri);
        }
        serviceAccountBuilder.endObject();
        return BytesReference.toBytes(BytesReference.bytes(serviceAccountBuilder));
    }

    public void testToTimeout() {
        assertEquals(-1, GoogleCloudStorageService.toTimeout(null).intValue());
        assertEquals(-1, GoogleCloudStorageService.toTimeout(TimeValue.ZERO).intValue());
        assertEquals(0, GoogleCloudStorageService.toTimeout(TimeValue.MINUS_ONE).intValue());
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
            assertEquals(proxyProjectId, GoogleCloudStorageService.getDefaultProjectId(proxy));
        }
    }

    private ProjectId projectIdForClusterClient() {
        return randomBoolean() ? ProjectId.DEFAULT : null;
    }
}
