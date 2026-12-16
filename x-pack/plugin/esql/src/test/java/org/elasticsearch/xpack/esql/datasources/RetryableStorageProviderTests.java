/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class RetryableStorageProviderTests extends ESTestCase {

    private static final DirectBufferFactory FACTORY = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);

    public void testNewObjectWrapsWithRetry() throws IOException {
        AtomicInteger streamCalls = new AtomicInteger();
        StorageObject inner = stubObject("s3://bucket/file.csv", () -> {
            if (streamCalls.incrementAndGet() < 2) {
                throw new SocketTimeoutException("timeout");
            }
            return new ByteArrayInputStream("data".getBytes(StandardCharsets.UTF_8));
        });
        StorageProvider delegate = stubProvider(inner);
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        StorageObject obj = provider.newObject(StoragePath.of("s3://bucket/file.csv"));
        InputStream stream = obj.newStream();
        assertEquals("data", new String(stream.readAllBytes(), StandardCharsets.UTF_8));
        assertEquals(2, streamCalls.get());
    }

    public void testNewObjectWithLengthWrapsWithRetry() throws IOException {
        AtomicInteger streamCalls = new AtomicInteger();
        StorageObject inner = stubObject("s3://bucket/file.csv", () -> {
            if (streamCalls.incrementAndGet() < 2) {
                throw new SocketTimeoutException("timeout");
            }
            return new ByteArrayInputStream("data".getBytes(StandardCharsets.UTF_8));
        });
        StorageProvider delegate = stubProvider(inner);
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        StorageObject obj = provider.newObject(StoragePath.of("s3://bucket/file.csv"), 100);
        InputStream stream = obj.newStream();
        assertEquals("data", new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    }

    public void testListObjectsRetriesOnTransientFailure() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                if (calls.incrementAndGet() < 2) {
                    throw new SocketTimeoutException("timeout");
                }
                return new StorageIterator() {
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
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        StorageIterator iter = provider.listObjects(StoragePath.of("s3://bucket/prefix"), true);
        assertFalse(iter.hasNext());
        assertEquals(2, calls.get());
    }

    public void testLazyListObjectsRetriesPagesWithoutRecreatingOrDuplicatingIterator() throws IOException {
        StorageEntry first = new StorageEntry(StoragePath.of("s3://bucket/prefix/first.csv"), 10, Instant.EPOCH);
        StorageEntry second = new StorageEntry(StoragePath.of("s3://bucket/prefix/second.csv"), 20, Instant.EPOCH);
        AtomicInteger listCalls = new AtomicInteger();
        AtomicInteger nextCalls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                listCalls.incrementAndGet();
                return new StorageIterator() {
                    private int index;
                    private boolean firstPageFailed;
                    private boolean secondPageFailed;

                    @Override
                    public boolean hasNext() {
                        if (index == 0 && firstPageFailed == false) {
                            firstPageFailed = true;
                            throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                        }
                        if (index == 1 && secondPageFailed == false) {
                            secondPageFailed = true;
                            throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L);
                        }
                        return index < 2;
                    }

                    @Override
                    public StorageEntry next() {
                        nextCalls.incrementAndGet();
                        return index++ == 0 ? first : second;
                    }

                    @Override
                    public void close() {}
                };
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        List<StorageEntry> entries = new ArrayList<>();
        try (StorageIterator iterator = provider.listObjects(StoragePath.of("s3://bucket/prefix"), true)) {
            while (iterator.hasNext()) {
                entries.add(iterator.next());
            }
        }

        assertEquals(List.of(first, second), entries);
        assertEquals("page retries must preserve the original iterator and continuation state", 1, listCalls.get());
        assertEquals("each entry must be consumed exactly once", 2, nextCalls.get());
    }

    public void testListObjectsPageRetriesOnTransientFailure() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://bucket/prefix/file.csv"), 10, Instant.EPOCH);
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, String token) throws IOException {
                if (calls.incrementAndGet() < 2) {
                    throw new SocketTimeoutException("timeout");
                }
                return new ListingPage(List.of(entry), "next");
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        ListingPage page = provider.listObjectsPage(StoragePath.of("s3://bucket/prefix"), "file", true, null);
        assertEquals(List.of(entry), page.entries());
        assertEquals("next", page.nextToken());
        assertEquals(2, calls.get());
    }

    public void testListObjectsPageForwardsNullDefault() throws IOException {
        RetryableStorageProvider provider = new RetryableStorageProvider(new StubStorageProvider() {}, new RetryPolicy(3, 1, 10));
        assertNull(provider.listObjectsPage(StoragePath.of("s3://bucket/prefix"), "", true, null));
    }

    public void testExistsRetriesOnTransientFailure() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public boolean exists(StoragePath path) throws IOException {
                if (calls.incrementAndGet() < 2) {
                    throw new SocketTimeoutException("timeout");
                }
                return true;
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        assertTrue(provider.exists(StoragePath.of("s3://bucket/file.csv")));
        assertEquals(2, calls.get());
    }

    public void testObjectMetadataRetriesOnTransientFailure() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public StorageEntry objectMetadata(StoragePath path) throws IOException {
                if (calls.incrementAndGet() < 2) {
                    throw new SocketTimeoutException("timeout");
                }
                return new StorageEntry(path, 42L, Instant.EPOCH);
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        assertEquals(42L, provider.objectMetadata(StoragePath.of("s3://bucket/file.csv")).length());
        assertEquals(2, calls.get());
    }

    public void testSupportedSchemesDelegates() {
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public List<String> supportedSchemes() {
                return List.of("s3", "gs");
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, RetryPolicy.DEFAULT);
        assertEquals(List.of("s3", "gs"), provider.supportedSchemes());
    }

    public void testReadBytesAsyncRetriesOnTransientFailure() throws Exception {
        AtomicInteger asyncCalls = new AtomicInteger();
        StorageObject inner = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream("data".getBytes(StandardCharsets.UTF_8));
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream("data".getBytes(StandardCharsets.UTF_8));
            }

            @Override
            public long length() {
                return 4;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("s3://bucket/file.csv");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (asyncCalls.incrementAndGet() < 3) {
                    listener.onFailure(new SocketTimeoutException("timeout"));
                } else {
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap("async-data".getBytes(StandardCharsets.UTF_8)), () -> {}));
                }
            }
        };
        StorageProvider delegate = stubProvider(inner);
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));

        StorageObject obj = provider.newObject(StoragePath.of("s3://bucket/file.csv"));
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try {
            PlainActionFuture<DirectReadBuffer> future = new PlainActionFuture<>();
            obj.readBytesAsync(0, 10, FACTORY, exec, future);
            try (DirectReadBuffer result = future.actionGet()) {
                byte[] bytes = new byte[result.buffer().remaining()];
                result.buffer().get(bytes);
                assertEquals("async-data", new String(bytes, StandardCharsets.UTF_8));
                assertEquals(3, asyncCalls.get());
            }
        } finally {
            exec.shutdown();
            exec.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    public void testEveryNewObjectOverloadCompletesAsyncReadUnderIssuingContext() throws Exception {
        String identityHeader = "X-Test-Identity";
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExecutorService sdkThread = Executors.newSingleThreadExecutor();
        try {
            // A real object cannot be used: the test must control the completing thread, which a storage SDK callback thread does by
            // completing the read with an empty ThreadContext.
            StorageObject inner = new StorageObject() {
                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

                @Override
                public String version() {
                    return "v1";
                }

                @Override
                public StorageIdentity storageIdentity() {
                    return AbstractTestStorageObject.NOOP;
                }

                @Override
                public InputStream newStream() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public InputStream newStream(long position, long length) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long length() {
                    return 4;
                }

                @Override
                public Instant lastModified() {
                    return Instant.now();
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("s3://bucket/file.csv");
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    sdkThread.execute(() -> {
                        try (ThreadContext.StoredContext ignored = threadContext.newEmptyContext()) {
                            listener.onResponse(new DirectReadBuffer(ByteBuffer.allocate(4), () -> {}));
                        }
                    });
                }
            };
            RetryableStorageProvider provider = new RetryableStorageProvider(
                stubProvider(inner),
                RetryScheduler.DIRECT,
                path -> new RetryPolicy(3, 1, 10),
                threadContext
            );
            StoragePath path = StoragePath.of("s3://bucket/file.csv");
            threadContext.putHeader(identityHeader, "issuing-user");
            List<StorageObject> objects = List.of(
                provider.newObject(path),
                provider.newObject(path, 100),
                provider.newObject(path, 100, Instant.now()),
                provider.newObject(path, 100, Instant.now(), "v1")
            );
            for (StorageObject obj : objects) {
                PlainActionFuture<String> observed = new PlainActionFuture<>();
                obj.startReadBytesAsync(0, 4, FACTORY, Runnable::run, ActionListener.wrap(buffer -> {
                    buffer.close();
                    observed.onResponse(threadContext.getHeader(identityHeader));
                }, observed::onFailure));
                assertEquals("issuing-user", observed.get(10, TimeUnit.SECONDS));
            }
        } finally {
            terminate(sdkThread);
        }
    }

    public void testListObjectsPageDoesNotRetryInvalidContinuationToken() {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, String token) throws IOException {
                calls.incrementAndGet();
                throw new InvalidListingContinuationException("rejected token", new IOException("cause"));
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, new RetryPolicy(3, 1, 10));
        expectThrows(
            InvalidListingContinuationException.class,
            () -> provider.listObjectsPage(StoragePath.of("s3://bucket/prefix"), "", true, "tok-1")
        );
        assertEquals("InvalidListingContinuationException must not be retried", 1, calls.get());
    }

    public void testCloseClosesDelegate() throws IOException {
        AtomicInteger closeCalls = new AtomicInteger();
        StorageProvider delegate = new StubStorageProvider() {
            @Override
            public void close() {
                closeCalls.incrementAndGet();
            }
        };
        RetryableStorageProvider provider = new RetryableStorageProvider(delegate, RetryPolicy.DEFAULT);
        provider.close();
        assertEquals(1, closeCalls.get());
    }

    private static StorageObject stubObject(String location, IOStreamSupplier streamSupplier) {
        StoragePath path = StoragePath.of(location);
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() throws IOException {
                return streamSupplier.get();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                return streamSupplier.get();
            }

            @Override
            public long length() {
                return 100;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }
        };
    }

    private static StorageProvider stubProvider(StorageObject object) {
        return new StubStorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                return object;
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return object;
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return object;
            }
        };
    }

    @FunctionalInterface
    interface IOStreamSupplier {
        InputStream get() throws IOException;
    }

    private abstract static class StubStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to these retry tests
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of();
        }

        @Override
        public void close() {}
    }
}
