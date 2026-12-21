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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.SuppressForbidden;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Verifies that no Microsoft partner attribution tokens are sent when {@code repository.azure.partner_attribution.enabled} is
 * {@code false}, and that the Azure SDK's own user agent is left untouched.
 */
@SuppressForbidden(reason = "use a http server")
public class AzurePartnerAttributionDisabledTests extends AbstractAzureServerTestCase {

    private final List<String> userAgents = new CopyOnWriteArrayList<>();

    @Override
    protected Settings clientSettings() {
        return Settings.builder().put(AzureClientProvider.PARTNER_ATTRIBUTION_ENABLED.getKey(), false).build();
    }

    @Before
    public void configureAzureHandler() {
        final var azureHandler = new AzureHttpHandler(ACCOUNT, CONTAINER, null, MockAzureBlobStore.LeaseExpiryPredicate.NEVER_EXPIRE);
        httpServer.createContext("/", exchange -> {
            userAgents.add(exchange.getRequestHeaders().getFirst("User-Agent"));
            azureHandler.handle(exchange);
        });
    }

    public void testNoAttributionWhenDisabled() throws IOException {
        final BlobContainer blobContainer = createBlobContainer(1);
        final byte[] bytes = randomByteArrayOfLength(randomIntBetween(1, 1024));

        // one request on the asynchronous client and one on the synchronous client
        blobContainer.writeBlob(randomPurpose(), "no_attribution_blob", new ByteArrayInputStream(bytes), bytes.length, false);
        assertTrue(blobContainer.blobExists(randomPurpose(), "no_attribution_blob"));

        assertFalse(userAgents.isEmpty());
        for (String userAgent : userAgents) {
            assertNotNull("missing User-Agent header", userAgent);
            assertThat(userAgent, not(containsString("APN/1.0")));
            assertThat(userAgent, containsString("azsdk-java-azure-storage-blob"));
        }
    }
}
