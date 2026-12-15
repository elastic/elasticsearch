/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import fixture.azure.AzureHttpHandler;

import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.rest.RestStatus;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Verifies, against a local HTTP server, that the clients created by {@link AzureClientProvider} send the Microsoft partner attribution
 * tokens in the User-Agent header of every request, including retried requests, followed by the Azure SDK's own user agent.
 */
@SuppressForbidden(reason = "use a http server")
public class AzurePartnerAttributionTests extends AbstractAzureServerTestCase {

    private static final String BLOB = "partner_attribution_blob";

    /**
     * {@link AzureBlobContainer#blobExists} uses the SDK's synchronous client.
     */
    public void testSyncClientRequestsAreAttributedAcrossRetries() throws IOException {
        final List<String> userAgents = new CopyOnWriteArrayList<>();
        final AtomicInteger requests = new AtomicInteger();
        final BlobContainer blobContainer = createBlobContainer(3);
        httpServer.createContext(storageEndpoint(blobContainer), exchange -> {
            try {
                Streams.readFully(exchange.getRequestBody());
                userAgents.add(exchange.getRequestHeaders().getFirst("User-Agent"));
                if (requests.incrementAndGet() == 1) {
                    // force a retry
                    AzureHttpHandler.sendError(exchange, RestStatus.SERVICE_UNAVAILABLE);
                } else {
                    exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                    exchange.getResponseHeaders().add("x-ms-blob-content-length", "0");
                    exchange.getResponseHeaders().add("Content-Length", "0");
                    exchange.getResponseHeaders().add("x-ms-blob-type", "blockblob");
                    exchange.sendResponseHeaders(RestStatus.OK.getStatus(), -1);
                }
            } finally {
                exchange.close();
            }
        });

        assertTrue(blobContainer.blobExists(randomPurpose(), BLOB));
        assertPartnerAttribution(userAgents);
    }

    /**
     * {@link AzureBlobContainer#writeBlob} uses the SDK's asynchronous client.
     */
    public void testAsyncClientRequestsAreAttributedAcrossRetries() throws IOException {
        final List<String> userAgents = new CopyOnWriteArrayList<>();
        final AtomicInteger requests = new AtomicInteger();
        final byte[] bytes = randomByteArrayOfLength(randomIntBetween(1, 1024));
        final BlobContainer blobContainer = createBlobContainer(3);
        httpServer.createContext(storageEndpoint(blobContainer), exchange -> {
            try {
                Streams.readFully(exchange.getRequestBody());
                userAgents.add(exchange.getRequestHeaders().getFirst("User-Agent"));
                if (requests.incrementAndGet() == 1) {
                    // force a retry
                    AzureHttpHandler.sendError(exchange, RestStatus.SERVICE_UNAVAILABLE);
                } else {
                    exchange.getResponseHeaders().add("x-ms-request-server-encrypted", "false");
                    exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);
                }
            } finally {
                exchange.close();
            }
        });

        blobContainer.writeBlob(randomPurpose(), BLOB, new ByteArrayInputStream(bytes), bytes.length, false);
        assertPartnerAttribution(userAgents);
    }

    private static String storageEndpoint(BlobContainer blobContainer) {
        return "/" + ACCOUNT + "/" + CONTAINER + "/" + blobContainer.path().buildAsString() + BLOB;
    }

    /**
     * Asserts that there was at least one retry and that every received User-Agent is the APN prefix, exactly once, followed by the
     * Azure SDK's own user agent.
     */
    private static void assertPartnerAttribution(List<String> userAgents) {
        assertThat(userAgents, hasSize(greaterThanOrEqualTo(2)));
        final String prefix = AzureClientProvider.APN_USER_AGENT_PREFIX;
        for (String userAgent : userAgents) {
            assertNotNull("missing User-Agent header", userAgent);
            assertTrue(userAgent, userAgent.startsWith(prefix + " "));
            assertEquals("APN prefix must appear exactly once in [" + userAgent + "]", -1, userAgent.indexOf(prefix, prefix.length()));
            assertThat(userAgent, containsString("azsdk-java-azure-storage-blob"));
        }
    }
}
