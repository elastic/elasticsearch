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
import fixture.azure.MockAzureBlobStore;

import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.rest.RestStatus;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Verifies, using real blob operations against the {@link AzureHttpHandler} fixture, that the clients created by
 * {@link AzureClientProvider} send the Microsoft partner attribution tokens, exactly once and ahead of the Azure SDK's own user agent,
 * in the User-Agent header of every request, including requests that are retried, on both the synchronous and asynchronous SDK clients.
 */
@SuppressForbidden(reason = "use a http server")
public class AzurePartnerAttributionTests extends AbstractAzureServerTestCase {

    private static final String BLOB = "partner_attribution_blob";

    private final List<String> userAgents = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failNextRequest = new AtomicBoolean();

    @Before
    public void configureAzureHandler() {
        final var azureHandler = new AzureHttpHandler(ACCOUNT, CONTAINER, null, MockAzureBlobStore.LeaseExpiryPredicate.NEVER_EXPIRE);
        httpServer.createContext("/", exchange -> {
            userAgents.add(exchange.getRequestHeaders().getFirst("User-Agent"));
            if (failNextRequest.compareAndSet(true, false)) {
                // fail the request with a retryable error so that the client sends it again
                try {
                    Streams.readFully(exchange.getRequestBody());
                    AzureHttpHandler.sendError(exchange, RestStatus.SERVICE_UNAVAILABLE);
                } finally {
                    exchange.close();
                }
            } else {
                azureHandler.handle(exchange);
            }
        });
    }

    public void testRequestsAreAttributedAcrossRetries() throws IOException {
        final BlobContainer blobContainer = createBlobContainer(3);
        final byte[] bytes = randomByteArrayOfLength(randomIntBetween(1, 1024));

        // writeBlob uses the SDK's asynchronous client; the first attempt fails and is retried
        failNextRequest.set(true);
        blobContainer.writeBlob(randomPurpose(), BLOB, new ByteArrayInputStream(bytes), bytes.length, false);

        // blobExists uses the SDK's synchronous client; the first attempt fails and is retried
        failNextRequest.set(true);
        assertTrue(blobContainer.blobExists(randomPurpose(), BLOB));

        // readBlob uses both clients; the first attempt fails and is retried
        failNextRequest.set(true);
        try (InputStream inputStream = blobContainer.readBlob(randomPurpose(), BLOB)) {
            assertArrayEquals(bytes, inputStream.readAllBytes());
        }

        // at least two requests (the failed attempt and its retry) for each of the three operations
        assertThat(userAgents, hasSize(greaterThanOrEqualTo(6)));
        final String prefix = AzureClientProvider.APN_USER_AGENT_PREFIX;
        for (String userAgent : userAgents) {
            assertNotNull("missing User-Agent header", userAgent);
            assertTrue(userAgent, userAgent.startsWith(prefix + " "));
            assertEquals("APN prefix must appear exactly once in [" + userAgent + "]", -1, userAgent.indexOf(prefix, prefix.length()));
            assertThat(userAgent, containsString("azsdk-java-azure-storage-blob"));
        }
    }
}
