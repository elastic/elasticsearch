/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.azure;

import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;
import com.carrotsearch.randomizedtesting.ThreadFilter;
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import com.sun.net.httpserver.HttpServer;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.test.AzureReactorThreadFilter;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;

/**
 * Tests {@link AzureStorageProvider#testConnection()} via a real {@link BlobServiceClient} pointed at a
 * {@link MockHttpServer}. Kept separate from {@link AzureStorageProviderTests} so the class-level
 * {@code @SuppressForbidden} and {@code @ThreadLeakFilters} annotations do not affect the simpler
 * provider-level tests that need neither.
 */
@SuppressForbidden(reason = "use a http server")
@ThreadLeakFilters(filters = { AzureReactorThreadFilter.class, AzureStorageProviderConnectionTests.ReactorParallelThreadFilter.class })
public class AzureStorageProviderConnectionTests extends ESTestCase {

    public static final class ReactorParallelThreadFilter implements ThreadFilter {
        @Override
        public boolean reject(Thread t) {
            return t.getName().startsWith("parallel-");
        }
    }

    /**
     * When {@code getAccountInfo()} returns 403 with {@code x-ms-error-code: AuthorizationPermissionMismatch},
     * {@link AzureStorageProvider#testConnection()} must return normally: the credentials were accepted
     * but are scoped narrower than the account-level probe.
     */
    public void testTestConnectionContainerScoped403Succeeds() throws IOException {
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getResponseHeaders().add("x-ms-error-code", "AuthorizationPermissionMismatch");
            exchange.sendResponseHeaders(403, 0);
            exchange.close();
        });
        server.start();
        try {
            BlobServiceClient client = newBlobServiceClient(server);
            AzureStorageProvider provider = new AzureStorageProvider(client);
            provider.testConnection();
        } finally {
            server.stop(0);
        }
    }

    /**
     * When {@code getAccountInfo()} returns 403 with {@code x-ms-error-code: AuthenticationFailed},
     * {@link AzureStorageProvider#testConnection()} must NOT swallow the exception —
     * wrong credentials must propagate so the API reports a failure.
     * <p>
     * This is the regression guard for the {@code isContainerScoped403} guard: if the guard is
     * removed or widened to all 403s, this test catches the regression.
     */
    public void testTestConnectionAuthenticationFailed403IsFailure() throws IOException {
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getResponseHeaders().add("x-ms-error-code", "AuthenticationFailed");
            exchange.sendResponseHeaders(403, 0);
            exchange.close();
        });
        server.start();
        try {
            BlobServiceClient client = newBlobServiceClient(server);
            AzureStorageProvider provider = new AzureStorageProvider(client);
            BlobStorageException ex = expectThrows(BlobStorageException.class, provider::testConnection);
            assertEquals(403, ex.getStatusCode());
        } finally {
            server.stop(0);
        }
    }

    /**
     * A 403 without {@code x-ms-error-code} (for example from an egress proxy that never reached Azure) is not proof
     * that the credentials were accepted, so it must be reported as a failure.
     */
    public void testTestConnectionBare403IsFailure() throws IOException {
        HttpServer server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(403, -1);
            exchange.close();
        });
        server.start();
        try {
            BlobServiceClient client = newBlobServiceClient(server);
            AzureStorageProvider provider = new AzureStorageProvider(client);
            BlobStorageException ex = expectThrows(BlobStorageException.class, provider::testConnection);
            assertEquals(403, ex.getStatusCode());
        } finally {
            server.stop(0);
        }
    }

    private static BlobServiceClient newBlobServiceClient(HttpServer server) {
        String endpoint = "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort() + "/devstoreaccount1";
        // Azurite's well-known dev-storage shared key — value comes from public Azure SDK docs.
        // Used here only to satisfy the SDK's auth-header-signing pipeline against our local server.
        String connectionString = "DefaultEndpointsProtocol=http;"
            + "AccountName=devstoreaccount1;"
            + "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
            + "BlobEndpoint="
            + endpoint;
        // maxTries=1: no retries so a 403 surfaces immediately.
        RequestRetryOptions noRetries = new RequestRetryOptions(
            RetryPolicyType.FIXED,
            1,
            (int) Duration.ofSeconds(5).getSeconds(),
            1L,
            1L,
            null
        );
        return new BlobServiceClientBuilder().connectionString(connectionString).retryOptions(noRetries).buildClient();
    }
}
