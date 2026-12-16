/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobStoreException;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.repositories.RepositoryException;
import org.elasticsearch.repositories.blobstore.RequestedRangeNotSatisfiedException;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * One blob read through a {@link BlobContainer}. Store-agnostic: every store-specific decision is the adapter's.
 *
 * <p>Async reads use the SPI default, which runs the blocking read on the executor ES|QL supplies. Reporting
 * {@link #supportsNativeAsync()} as {@code true} keeps the Parquet reader's prefetch and two-phase paths on, while
 * {@link #readBytesAsyncReleasesExecutor()} stays {@code false} because the executor thread is held for the read.
 * Our GCS object makes the same pair of choices.
 *
 * <p>Length and last-modified time come from the listing entry this object was created from, or from a stat, which a
 * {@code BlobContainer} only offers as a one-name listing.
 *
 * <p>{@link #version()} is always {@code null}, which keeps this object out of the footer cache. A {@code BlobContainer}
 * read cannot be made conditional on a version, so a footer cached under the listing's version could be served
 * together with data pages read from a newer object of the same length. The listing's version still reaches ES|QL
 * through {@link #probedVersion()} and the listing entries, where it keys metadata caches rather than reads.
 */
final class BlobStoreStorageObject extends AbstractMeteredStorageObject {

    private final StoreAdapter<?> adapter;
    private final Supplier<BlobContainer> containerSupplier;
    private final String blobName;
    private final StoragePath path;
    private final StorageIdentity identity;

    private long length;
    private Instant lastModified;
    private String listedVersion;
    private boolean statted;

    BlobStoreStorageObject(
        StoreAdapter<?> adapter,
        Supplier<BlobContainer> containerSupplier,
        String blobName,
        StoragePath path,
        StorageIdentity identity,
        long length,
        @Nullable Instant lastModified,
        @Nullable String listedVersion
    ) {
        this.adapter = adapter;
        this.containerSupplier = containerSupplier;
        this.blobName = blobName;
        this.path = path;
        this.identity = identity;
        this.length = length;
        this.lastModified = lastModified;
        this.listedVersion = listedVersion;
    }

    @Override
    public StorageIdentity storageIdentity() {
        return identity;
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        if (position < 0) {
            throw new IllegalArgumentException("position must be non-negative, got: " + position);
        }
        final InputStream raw;
        try {
            if (length == READ_TO_END) {
                if (position == 0) {
                    raw = container().readBlob(adapter.purpose(), blobName);
                } else if (this.length >= 0) {
                    raw = read(position, Math.max(0, this.length - position));
                } else {
                    // Open-ended without asking for the length first, as the SPI requires; a position at or past the
                    // end is an empty stream, not a failure.
                    InputStream openEnded;
                    try {
                        openEnded = container().readBlob(adapter.purpose(), blobName, position, Long.MAX_VALUE - position);
                    } catch (RequestedRangeNotSatisfiedException e) {
                        openEnded = InputStream.nullInputStream();
                    }
                    raw = openEnded;
                }
            } else {
                raw = read(position, length);
            }
        } catch (Exception e) {
            throw rethrowOrWrap(adapter.classify(e, path), path);
        }
        return metered(new TypingInputStream(raw));
    }

    private InputStream read(long position, long len) throws IOException {
        if (len == 0) {
            return new ByteArrayInputStream(new byte[0]);
        }
        return container().readBlob(adapter.purpose(), blobName, position, len);
    }

    /**
     * Not cached: every use goes back through the provider, which checks the operator's managed-identity setting, so
     * once it is turned off, the next call on an object already in use is refused too. A stream opened before then
     * reads on to its end. The provider's store lookup is a map read.
     */
    private BlobContainer container() {
        return containerSupplier.get();
    }

    @Override
    public long length() throws IOException {
        if (length < 0) {
            stat();
        }
        return length;
    }

    @Override
    public long knownLength() {
        return length >= 0 ? length : READ_TO_END;
    }

    @Override
    public Instant lastModified() throws IOException {
        if (lastModified == null && statted == false) {
            stat();
        }
        return lastModified;
    }

    @Override
    public String version() {
        return null;
    }

    @Override
    public String probedVersion() {
        if (listedVersion == null && statted == false) {
            try {
                stat();
            } catch (IOException e) {
                return null;
            }
        }
        return listedVersion;
    }

    @Override
    public boolean exists() throws IOException {
        try {
            return container().blobExists(adapter.purpose(), blobName);
        } catch (Exception e) {
            throw rethrowOrWrap(adapter.classify(e, path), path);
        }
    }

    @Override
    public StoragePath path() {
        return path;
    }

    @Override
    public boolean supportsNativeAsync() {
        return true;
    }

    @Override
    public boolean readBytesAsyncReleasesExecutor() {
        return false;
    }

    /**
     * A {@code BlobContainer} has no stat call; a listing with the blob's full name as prefix returns its metadata
     * in one request. The listing can also return longer names sharing the prefix, so the exact name is looked up.
     */
    private synchronized void stat() throws IOException {
        if (statted) {
            return;
        }
        final BlobMetadata metadata;
        try {
            metadata = container().listBlobsByPrefix(adapter.purpose(), blobName).get(blobName);
        } catch (Exception e) {
            throw rethrowOrWrap(adapter.classify(e, path), path);
        }
        if (metadata == null) {
            throw new NoSuchFileException(path.toString());
        }
        length = metadata.length();
        if (lastModified == null) {
            lastModified = metadata.lastModified();
        }
        if (listedVersion == null) {
            listedVersion = metadata.version();
        }
        statted = true;
    }

    /**
     * Returns the {@link IOException} for the caller to throw for a failure of the store, or throws the failure itself
     * when it is not one: ES|QL's own typed failures (retryable or not), and any other runtime exception, which is a bug
     * or a rejection that must keep its own type and status. A store failure is an I/O failure, an adapter's typed
     * client failure, or the blob-store layer's own exceptions. Its message names {@code path} rather than the store's
     * relative key, which ES|QL would not recognise as a storage location to withhold.
     */
    static IOException rethrowOrWrap(Exception e, StoragePath path) {
        if (e instanceof NoSuchFileException) {
            return new NoSuchFileException(path.toString());
        }
        if (e instanceof IOException || e instanceof BlobStoreException || e instanceof RepositoryException) {
            return new IOException("failed to access [" + path + "]", e);
        }
        if (e instanceof RuntimeException re) {
            throw re;
        }
        return new IOException("failed to access [" + path + "]", e);
    }

    /** Passes failures from the store's stream through the adapter, so mid-read throttling is retryable too. */
    private final class TypingInputStream extends FilterInputStream {
        TypingInputStream(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            try {
                return super.read();
            } catch (Exception e) {
                throw rethrowOrWrap(adapter.classify(e, path), path);
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                return in.read(b, off, len);
            } catch (Exception e) {
                throw rethrowOrWrap(adapter.classify(e, path), path);
            }
        }

        @Override
        public long skip(long n) throws IOException {
            try {
                return in.skip(n);
            } catch (Exception e) {
                throw rethrowOrWrap(adapter.classify(e, path), path);
            }
        }
    }
}
