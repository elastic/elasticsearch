/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;

import java.io.IOException;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ConcurrencyLimitedStorageProviderTests extends ESTestCase {

    public void testListObjectsAcquiresPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(5, false));
        StorageProvider delegate = mock(StorageProvider.class);
        StorageIterator emptyIterator = new StorageIterator() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public StorageEntry next() {
                return null;
            }

            @Override
            public void close() {}
        };
        // The three-argument form, because that is the one the provider calls: its two-argument entry point
        // forwards to it. A mock does not run the interface default, so stubbing only the two-argument form
        // leaves the call the provider makes returning null, and the wrapper closes a null delegate.
        when(delegate.listObjects(any(), any(), anyBoolean())).thenReturn(emptyIterator);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        assertEquals(5, limiter.availablePermits());

        try (StorageIterator iter = provider.listObjects(StoragePath.of("s3://bucket/prefix"), true)) {
            assertEquals(4, limiter.availablePermits());
        }
        assertEquals(5, limiter.availablePermits());
    }

    /**
     * One LIST, fully materialized: the permit brackets the call, like {@code exists} / {@code listChildren},
     * and is not held after the page returns the way a {@code listObjects} iterator's permit is.
     */
    public void testListObjectsPageAcquiresAndReleasesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageProvider delegate = mock(StorageProvider.class);
        ListingPage page = new ListingPage(List.of(), "tok");
        when(delegate.listObjectsPage(any(), any(), anyBoolean(), nullable(String.class))).thenReturn(page);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        assertEquals(3, limiter.availablePermits());

        ListingPage result = provider.listObjectsPage(StoragePath.of("s3://bucket/prefix"), "part-", true, null);
        assertEquals("tok", result.nextToken());
        assertEquals(3, limiter.availablePermits());
    }

    public void testListObjectsPageReleasesPermitOnException() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageProvider delegate = mock(StorageProvider.class);
        when(delegate.listObjectsPage(any(), any(), anyBoolean(), nullable(String.class))).thenThrow(new IOException("network error"));

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        expectThrows(IOException.class, () -> provider.listObjectsPage(StoragePath.of("s3://bucket/prefix"), "part-", true, null));
        assertEquals(3, limiter.availablePermits());
    }

    public void testExistsAcquiresAndReleasesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageProvider delegate = mock(StorageProvider.class);
        when(delegate.exists(any())).thenReturn(true);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        assertEquals(3, limiter.availablePermits());

        boolean result = provider.exists(StoragePath.of("s3://bucket/key"));
        assertTrue(result);
        assertEquals(3, limiter.availablePermits());
    }

    public void testExistsReleasesPermitOnException() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(3, false));
        StorageProvider delegate = mock(StorageProvider.class);
        when(delegate.exists(any())).thenThrow(new IOException("network error"));

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        expectThrows(IOException.class, () -> provider.exists(StoragePath.of("s3://bucket/key")));
        assertEquals(3, limiter.availablePermits());
    }

    /**
     * A provider-level permit-acquire timeout (e.g. during listing / exists probes) is back-pressure, so it must
     * surface as the retryable 503-class {@link ExternalUnavailableException}, not a plain non-retryable IOException.
     */
    public void testPermitExhaustionThrowsRetryable503() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false), 50);
        StorageProvider delegate = mock(StorageProvider.class);
        StorageIterator emptyIterator = new StorageIterator() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public StorageEntry next() {
                return null;
            }

            @Override
            public void close() {}
        };
        // The three-argument form, because that is the one the provider calls: its two-argument entry point
        // forwards to it. A mock does not run the interface default, so stubbing only the two-argument form
        // leaves the call the provider makes returning null, and the wrapper closes a null delegate.
        when(delegate.listObjects(any(), any(), anyBoolean())).thenReturn(emptyIterator);
        when(delegate.exists(any())).thenReturn(true);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        // Hold the single permit by leaving the list iterator open, then force a second acquire to time out.
        StorageIterator held = provider.listObjects(StoragePath.of("s3://bucket/prefix"), true);
        try {
            ExternalUnavailableException thrown = expectThrows(
                ExternalUnavailableException.class,
                () -> provider.exists(StoragePath.of("s3://bucket/key"))
            );
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
            assertFalse("node-local permit exhaustion is not a remote throttle", thrown.throttling());
            assertTrue("permit exhaustion must be retryable", RetryPolicy.DEFAULT.isRetryable(thrown));
            assertThat(thrown.getMessage(), containsString(thrown.getCause().getMessage()));
            assertEquals(1, thrown.getMessage().toLowerCase(Locale.ROOT).split("timed out", -1).length - 1);
        } finally {
            held.close();
        }
    }

    public void testPermitAcquireInterruptThrowsNonRetryableRejection() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        StorageProvider delegate = mock(StorageProvider.class);
        StorageIterator emptyIterator = new StorageIterator() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public StorageEntry next() {
                return null;
            }

            @Override
            public void close() {}
        };
        // The three-argument form, because that is the one the provider calls: its two-argument entry point
        // forwards to it. A mock does not run the interface default, so stubbing only the two-argument form
        // leaves the call the provider makes returning null, and the wrapper closes a null delegate.
        when(delegate.listObjects(any(), any(), anyBoolean())).thenReturn(emptyIterator);
        when(delegate.exists(any())).thenReturn(true);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        StorageIterator held = provider.listObjects(StoragePath.of("s3://bucket/prefix"), true);
        try {
            Thread.currentThread().interrupt();
            EsRejectedExecutionException thrown = expectThrows(
                EsRejectedExecutionException.class,
                () -> provider.exists(StoragePath.of("s3://bucket/key"))
            );
            assertEquals("Interrupted while acquiring a concurrency permit", thrown.getMessage());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(thrown));
            assertFalse("an interrupt is not back-pressure and must not be retried", RetryPolicy.DEFAULT.isRetryable(thrown));
            assertTrue("the caught interrupt must be preserved as the cause", thrown.getCause() instanceof InterruptedException);
            assertTrue("the interrupt status must be restored for the caller", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            held.close();
        }
    }

    public void testNewObjectReturnsConcurrencyLimitedObject() {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(5, false));
        StorageProvider delegate = mock(StorageProvider.class);
        StorageObject mockObj = mock(StorageObject.class);
        when(delegate.newObject(any(StoragePath.class))).thenReturn(mockObj);

        ConcurrencyLimitedStorageProvider provider = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        StorageObject obj = provider.newObject(StoragePath.of("s3://bucket/key"));
        assertNotNull(obj);
        assertTrue(obj instanceof ConcurrencyLimitedStorageObject);
    }
}
