/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageRetryStrategy;

import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.protocol.HttpContext;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Locale;

import javax.net.ssl.SSLException;

import static org.hamcrest.Matchers.equalTo;

public class GoogleCloudStorageClientBuilderTests extends ESTestCase {

    public void testClientConstruction() throws Exception {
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
        final var clientBuilder = new GoogleCloudStorageClientBuilder() {
            @Override
            void notifyProxyIsSet(Proxy p) {
                proxy.set(p);
            }
        };
        final var clientSettings = GoogleCloudStorageClientSettings.load(settings).get(clientName);
        assertSettingDeprecationsAndWarnings(
            new Setting<?>[] { GoogleCloudStorageClientSettings.APPLICATION_NAME_SETTING.getConcreteSettingForNamespace(clientName) }
        );
        final var transport = clientBuilder.createHttpTransport(clientSettings);
        final var storage = clientBuilder.createClient(transport, clientSettings, new GcsRepositoryStatsCollector());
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
        assertThat(proxy.get().toString(), equalTo("HTTP @ /192.168.52.15:8080"));

        transport.shutdown();
    }

    private static TimeValue randomTimeout() {
        return rarely() ? randomBoolean() ? TimeValue.MINUS_ONE : TimeValue.ZERO : TimeValue.timeValueNanos(randomIntBetween(1, 2000000));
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

    /// Shape produced by `JsonResumableSessionPutTask` when a chunk PUT throws an `IOException`
    /// (`UploadFailureScenario.SCENARIO_0`): code 0, no reason, `SocketTimeoutException` cause.
    private static StorageException resumableUploadReadTimeout() {
        return new StorageException(0, "Unknown Error", null, new SocketTimeoutException("Read timed out"));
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
}
