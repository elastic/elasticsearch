/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Wraps a {@link StorageProvider} so that every {@link StorageObject} it produces
 * is automatically wrapped with retry logic for transient storage failures.
 * <p>
 * The reactive {@link AdaptiveBackoff} is selected per <em>throttle scope</em> (the store's own hot unit —
 * per-bucket for S3/GCS, per-account for Azure), not per scheme: a hot bucket backs off only its own traffic
 * instead of slowing every read on the same store. The scope's {@link RetryPolicy} (which carries that scope's
 * backoff) is looked up — cached, computed once per scope — when an object is created, since the path, hence the
 * scope, is known there. The two-arg constructor binds a single fixed policy for every path (used by tests and
 * any caller that does not need per-scope backoff).
 */
class RetryableStorageProvider extends DelegatingStorageProvider {

    private final StorageProvider delegate;
    private final RetryScheduler retryScheduler;
    private final Function<StoragePath, RetryPolicy> policyForScope;
    @Nullable
    private final ThreadContext threadContext;
    private final boolean stopOnThrottle;

    RetryableStorageProvider(StorageProvider delegate, RetryPolicy retryPolicy) {
        this(delegate, RetryScheduler.DIRECT, fixed(retryPolicy));
    }

    RetryableStorageProvider(StorageProvider delegate, RetryScheduler retryScheduler, Function<StoragePath, RetryPolicy> policyForScope) {
        this(delegate, retryScheduler, policyForScope, null);
    }

    RetryableStorageProvider(
        StorageProvider delegate,
        RetryScheduler retryScheduler,
        Function<StoragePath, RetryPolicy> policyForScope,
        @Nullable ThreadContext threadContext
    ) {
        this(delegate, retryScheduler, policyForScope, threadContext, false);
    }

    private RetryableStorageProvider(
        StorageProvider delegate,
        RetryScheduler retryScheduler,
        Function<StoragePath, RetryPolicy> policyForScope,
        @Nullable ThreadContext threadContext,
        boolean stopOnThrottle
    ) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate cannot be null");
        }
        if (retryScheduler == null) {
            throw new IllegalArgumentException("retryScheduler cannot be null");
        }
        if (policyForScope == null) {
            throw new IllegalArgumentException("policyForScope cannot be null");
        }
        this.delegate = delegate;
        this.retryScheduler = retryScheduler;
        this.policyForScope = policyForScope;
        this.threadContext = threadContext;
        this.stopOnThrottle = stopOnThrottle;
    }

    RetryableStorageProvider wrappingDelegate(UnaryOperator<StorageProvider> wrapper, boolean stopOnThrottle) {
        return new RetryableStorageProvider(wrapper.apply(delegate), retryScheduler, policyForScope, threadContext, stopOnThrottle);
    }

    /** A scope lookup that returns the same fixed policy for every path (no per-scope backoff). */
    private static Function<StoragePath, RetryPolicy> fixed(RetryPolicy policy) {
        if (policy == null) {
            throw new IllegalArgumentException("retryPolicy cannot be null");
        }
        return path -> policy;
    }

    /** The retry policy for this path's throttle scope (cached per scope; the scope carries its adaptive backoff). */
    private RetryPolicy policyFor(StoragePath path) {
        return policyForScope.apply(path);
    }

    @Override
    protected StorageProvider delegate() {
        return delegate;
    }

    @Override
    public StorageEntry objectMetadata(StoragePath path) throws IOException {
        return policyFor(path).execute(
            () -> delegate.objectMetadata(path),
            "objectMetadata",
            path,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return new RetryableStorageObject(delegate.newObject(path), policyFor(path), retryScheduler, threadContext, stopOnThrottle);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return new RetryableStorageObject(delegate.newObject(path, length), policyFor(path), retryScheduler, threadContext, stopOnThrottle);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return new RetryableStorageObject(
            delegate.newObject(path, length, lastModified),
            policyFor(path),
            retryScheduler,
            threadContext,
            stopOnThrottle
        );
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return new RetryableStorageObject(
            delegate.newObject(path, length, lastModified, version),
            policyFor(path),
            retryScheduler,
            threadContext,
            stopOnThrottle
        );
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return listObjects(prefix, "", recursive);
    }

    /** The retry unit is unchanged; only the prefix handed to the delegate is narrower. */
    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        RetryPolicy policy = policyFor(prefix);
        StorageIterator iterator = policy.execute(
            () -> delegate.listObjects(prefix, namePrefix, recursive),
            "listObjects",
            prefix,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
        return new RetryableStorageIterator(iterator, policy, prefix, stopOnThrottle);
    }

    /**
     * One LIST, fully materialized by the delegate, so the whole call retries as one unit. Unlike
     * {@link #listObjects}, there is no iterator whose later pages need a wrapper.
     */
    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        return policyFor(dir).execute(
            () -> delegate.listObjectsPage(dir, namePrefix, recursive, token),
            "listObjectsPage",
            dir,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    /** One LIST, fully materialized by the delegate, so the whole call retries as one unit. */
    @Override
    @Nullable
    public ListingPage listObjectsRangePage(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        int maxKeys,
        @Nullable String token
    ) throws IOException {
        return policyFor(dir).execute(
            () -> delegate.listObjectsRangePage(dir, namePrefix, recursive, startAfter, endInclusive, maxKeys, token),
            "listObjectsRangePage",
            dir,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        // Fully materialized by the delegate, so the whole call retries as one unit — no iterator to wrap.
        return policyFor(prefix).execute(
            () -> delegate.listChildren(prefix, limit),
            "listChildren",
            prefix,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return policyFor(path).execute(
            () -> delegate.exists(path),
            "exists",
            path,
            () -> {},
            RetryPolicy.RetryTelemetry.NONE,
            stopOnThrottle
        );
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    /**
     * Applies retries where lazy storage iterators actually fetch their next page. Iterator creation remains
     * covered by {@link #listObjects}; this wrapper keeps the same iterator and continuation state across retries.
     */
    private static final class RetryableStorageIterator implements StorageIterator {
        private final StorageIterator delegate;
        private final RetryPolicy retryPolicy;
        private final StoragePath prefix;
        private final boolean stopOnThrottle;

        private RetryableStorageIterator(StorageIterator delegate, RetryPolicy retryPolicy, StoragePath prefix, boolean stopOnThrottle) {
            this.delegate = delegate;
            this.retryPolicy = retryPolicy;
            this.prefix = prefix;
            this.stopOnThrottle = stopOnThrottle;
        }

        @Override
        public boolean hasPendingLazyRequest() {
            return delegate.hasPendingLazyRequest();
        }

        @Override
        public boolean hasNext() {
            try {
                return retryPolicy.execute(
                    delegate::hasNext,
                    "listObjects.hasNext",
                    prefix,
                    () -> {},
                    RetryPolicy.RetryTelemetry.NONE,
                    stopOnThrottle
                );
            } catch (IOException e) {
                // StorageIterator exposes lazy I/O through unchecked failures, so preserve that boundary contract.
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public StorageEntry next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            // Do not retry next() itself: an arbitrary iterator may already have advanced before throwing.
            return delegate.next();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
