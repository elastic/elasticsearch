/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.orc;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PositionedReadable;
import org.apache.hadoop.fs.Seekable;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Adapter that provides a Hadoop {@link FileSystem} backed by a {@link StorageObject}.
 *
 * <p>ORC's reader API requires a Hadoop {@link FileSystem} and {@link Path}. This adapter
 * wraps our storage abstraction to satisfy that contract, enabling ORC file reading from
 * any storage provider (HTTP, S3, local) without a real Hadoop installation.
 */
public class OrcStorageObjectAdapter extends FileSystem {
    private static final Logger logger = LogManager.getLogger(OrcStorageObjectAdapter.class);

    private final StorageObject storageObject;
    private final Path path;
    private final FooterByteCache.Key cacheKey;
    private final FooterByteCache footerBytes;
    private final CircuitBreaker breaker;

    /**
     * Creates an adapter for the given StorageObject.
     *
     * @param storageObject the storage object to adapt
     * @param footerBytes the footer byte cache to consult and seed on tail reads. The owning
     *                    format reader passes its own instance so all adapters it creates share
     *                    one cache
     * @param breaker circuit breaker charged for transient buffers allocated by async reads
     */
    @SuppressWarnings("this-escape")
    public OrcStorageObjectAdapter(StorageObject storageObject, FooterByteCache footerBytes, CircuitBreaker breaker) {
        if (storageObject == null) {
            throw new QlIllegalArgumentException("storageObject cannot be null");
        }
        if (breaker == null) {
            throw new QlIllegalArgumentException("breaker cannot be null");
        }
        this.storageObject = storageObject;
        this.footerBytes = footerBytes;
        this.breaker = breaker;
        this.path = new Path(storageObject.path().toString());
        try {
            this.cacheKey = FooterByteCache.Key.keyFor(storageObject);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read storage object length for [" + storageObject.path().objectName() + "]", e);
        }
        setConf(new Configuration(false));
    }

    /**
     * Returns the cache key identifying this file by {@code (path, length, version)}. Shared with
     * {@link FooterByteCache} and the parsed-footer cache held by {@link OrcFormatReader} so that
     * callers reusing this adapter can hit those caches without recomputing the key.
     */
    FooterByteCache.Key cacheKey() {
        return cacheKey;
    }

    @Override
    public URI getUri() {
        return path.toUri();
    }

    @Override
    public FSDataInputStream open(Path f, int bufferSize) throws IOException {
        return new FSDataInputStream(new StorageObjectInputStream(storageObject, footerBytes, breaker));
    }

    @Override
    public FSDataInputStream open(Path f) throws IOException {
        return open(f, 4096);
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
        long length = storageObject.length();
        return new FileStatus(length, false, 1, length, 0, path);
    }

    @Override
    public Path getWorkingDirectory() {
        return path.getParent();
    }

    // --- Unsupported write operations ---

    @Override
    public org.apache.hadoop.fs.FSDataOutputStream create(
        Path f,
        FsPermission permission,
        boolean overwrite,
        int bufferSize,
        short replication,
        long blockSize,
        Progressable progress
    ) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    @Override
    public org.apache.hadoop.fs.FSDataOutputStream append(Path f, int bufferSize, Progressable progress) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    @Override
    public boolean delete(Path f, boolean recursive) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    @Override
    public FileStatus[] listStatus(Path f) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    @Override
    public void setWorkingDirectory(Path newDir) {
        // no-op
    }

    @Override
    public boolean mkdirs(Path f, FsPermission permission) throws IOException {
        throw new UnsupportedOperationException("Read-only filesystem");
    }

    /**
     * InputStream implementation that bridges {@link StorageObject} to Hadoop's
     * {@link Seekable} and {@link PositionedReadable} interfaces required by
     * {@link FSDataInputStream}.
     */
    static class StorageObjectInputStream extends InputStream implements Seekable, PositionedReadable {
        private final StorageObject storageObject;
        private final FooterByteCache.Key cacheKey;
        private final FooterByteCache tailCache;
        private final DirectBufferFactory bufferFactory;
        private final Object stateLock = new Object();
        private final Set<InFlightRead> inFlightReads = new HashSet<>();
        private boolean closed;
        private InputStream currentStream;
        private long position;
        private long streamStartPosition;
        private final long length;

        private static final class InFlightRead {
            final CompletableFuture<Integer> future = new CompletableFuture<>();
            final Object copyLock = new Object();
            boolean cancelled;
            Releasable handle;

            Throwable cancel(Throwable failure) {
                Releasable toClose;
                synchronized (copyLock) {
                    if (cancelled) {
                        return null;
                    }
                    cancelled = true;
                    toClose = handle;
                    handle = null;
                }
                future.completeExceptionally(failure);
                if (toClose != null) {
                    try {
                        toClose.close();
                    } catch (Throwable closeFailure) {
                        return closeFailure;
                    }
                }
                return null;
            }
        }

        StorageObjectInputStream(StorageObject storageObject, FooterByteCache tailCache, CircuitBreaker breaker) throws IOException {
            this.storageObject = storageObject;
            this.tailCache = tailCache;
            this.bufferFactory = DirectBufferFactory.forBreaker(breaker);
            this.length = storageObject.length();
            this.cacheKey = StorageRetryCancellation.isSpeculativeRead() ? null : FooterByteCache.Key.keyFor(storageObject);
            this.position = 0;
            this.streamStartPosition = 0;
            this.currentStream = null;
        }

        // --- Seekable ---

        @Override
        public void seek(long pos) throws IOException {
            ensureOpen();
            if (pos < 0) {
                throw new IOException("Cannot seek to negative position: " + pos);
            }
            if (pos > length) {
                throw new IOException("Cannot seek beyond end of file: " + pos + " > " + length);
            }

            if (currentStream == null) {
                position = pos;
                return;
            }

            if (pos >= streamStartPosition && pos >= position) {
                long skipAmount = pos - position;
                if (skipAmount > 0) {
                    long skipped = currentStream.skip(skipAmount);
                    if (skipped != skipAmount) {
                        reopenStreamAt(pos);
                    } else {
                        position = pos;
                    }
                }
                return;
            }

            reopenStreamAt(pos);
        }

        @Override
        public long getPos() throws IOException {
            return position;
        }

        @Override
        public boolean seekToNewSource(long targetPos) throws IOException {
            return false;
        }

        // --- PositionedReadable ---

        @Override
        public int read(long pos, byte[] buffer, int offset, int len) throws IOException {
            ensureOpen();
            Objects.checkFromIndexSize(offset, len, buffer.length);
            if (pos < 0) {
                throw new IOException("Cannot read at negative position: " + pos);
            }
            if (len == 0) {
                return 0;
            }
            if (pos >= length) {
                return -1;
            }
            int fromCache = readFromTailCache(pos, buffer, offset, len);
            if (fromCache >= 0) {
                return fromCache;
            }

            int requestLen = (int) Math.min(len, length - pos);
            int bytesRead = readBytesAt(pos, requestLen, buffer, offset);
            if (bytesRead <= 0) {
                return -1;
            }

            // Opportunistic cache fill: uses pos + bytesRead (actual bytes returned) rather than
            // pos + len (requested bytes) because PositionedReadable.read may return a short read.
            // This caches a smaller suffix [length - bytesRead, length) which readFromTailCache
            // handles correctly — its bounds check rejects requests that span outside the cached region.
            if (cacheKey != null && pos + bytesRead == length) {
                byte[] tailBytes = new byte[bytesRead];
                System.arraycopy(buffer, offset, tailBytes, 0, bytesRead);
                tailCache.put(cacheKey, tailBytes);
            }
            return bytesRead;
        }

        @Override
        public void readFully(long pos, byte[] buffer, int offset, int len) throws IOException {
            ensureOpen();
            Objects.checkFromIndexSize(offset, len, buffer.length);
            if (len == 0) {
                return;
            }
            if (pos < 0) {
                throw new EOFException("Cannot read at negative position: " + pos);
            }
            if (pos > length - len) {
                throw new EOFException("Reached end of stream before reading " + len + " bytes");
            }
            boolean isTailRead = pos + len == length;

            if (cacheKey != null && isTailRead && len <= tailCache.maxEntryBytes()) {
                try {
                    byte[] tailBytes = tailCache.getOrLoad(cacheKey, k -> {
                        byte[] loaded = new byte[len];
                        readFullyFromStorage(pos, loaded, 0, len);
                        return loaded;
                    });
                    if (tailBytes.length > 0) {
                        long cachedStart = length - tailBytes.length;
                        if (pos >= cachedStart && pos + len <= length) {
                            int from = (int) (pos - cachedStart);
                            System.arraycopy(tailBytes, from, buffer, offset, len);
                            return;
                        }
                    }
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof CircuitBreakingException cbe) {
                        throw cbe;
                    }
                    if (cause instanceof InterruptedIOException iioe) {
                        throw iioe;
                    }
                    if (cause instanceof InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        InterruptedIOException iioe = new InterruptedIOException("Interrupted while reading external source");
                        iioe.initCause(ie);
                        throw iioe;
                    }
                    if (cause instanceof CancellationException ce) {
                        throw ce;
                    }
                    if (cause instanceof TaskCancelledException tce) {
                        throw tce;
                    }
                    if (cause instanceof Error err) {
                        throw err;
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        InterruptedIOException iioe = new InterruptedIOException("Interrupted while reading external source");
                        if (cause != null) {
                            iioe.initCause(cause);
                        }
                        throw iioe;
                    }
                    logger.debug("footer cache load failed; retrying direct I/O", cause);
                }
            }

            int fromCache = readFromTailCache(pos, buffer, offset, len);
            if (fromCache == len) {
                return;
            }

            readFullyFromStorage(pos, buffer, offset, len);

            if (cacheKey != null && pos + len == length) {
                byte[] tailBytes = new byte[len];
                System.arraycopy(buffer, offset, tailBytes, 0, len);
                tailCache.put(cacheKey, tailBytes);
            }
        }

        @Override
        public void readFully(long pos, byte[] buffer) throws IOException {
            readFully(pos, buffer, 0, buffer.length);
        }

        private int readFromTailCache(long pos, byte[] buffer, int offset, int len) {
            if (cacheKey == null) {
                return -1;
            }
            byte[] cached = tailCache.get(cacheKey);
            if (cached == null || cached.length == 0) {
                return -1;
            }
            long cachedStart = length - cached.length;
            if (pos >= cachedStart && pos <= length - len) {
                int from = (int) (pos - cachedStart);
                System.arraycopy(cached, from, buffer, offset, len);
                return len;
            }
            return -1;
        }

        private void readFullyFromStorage(long pos, byte[] buffer, int offset, int len) throws IOException {
            int remaining = len;
            int off = offset;
            long currentPos = pos;
            while (remaining > 0) {
                int bytesRead = readBytesAt(currentPos, remaining, buffer, off);
                if (bytesRead <= 0) {
                    throw new EOFException("Reached end of stream before reading " + len + " bytes");
                }
                currentPos += bytesRead;
                off += bytesRead;
                remaining -= bytesRead;
            }
        }

        /**
         * Executes a single positional read via {@link StorageObject#startReadBytesAsync}, keeping
         * listener dispatch inline ({@code Runnable::run}) so synchronous providers that do not
         * release the executor cannot deadlock. Tracks the operation so {@link #close()} and
         * interrupts cancel the in-flight handle outside locks and suppress late copies. Releases
         * {@link DirectReadBuffer} before publishing completion so transient breaker charges are
         * refunded before the caller allocates its next buffer.
         */
        private int readBytesAt(long pos, int requestLen, byte[] buffer, int offset) throws IOException {
            InFlightRead op = new InFlightRead();
            synchronized (stateLock) {
                if (closed) {
                    throw new IOException("Stream is closed");
                }
                inFlightReads.add(op);
            }

            try {
                final Releasable started;
                try {
                    started = storageObject.startReadBytesAsync(pos, requestLen, bufferFactory, Runnable::run, new ActionListener<>() {
                        @Override
                        public void onResponse(DirectReadBuffer drb) {
                            Integer copied = null;
                            Throwable failure = null;
                            try {
                                synchronized (op.copyLock) {
                                    if (op.cancelled) {
                                        return;
                                    }
                                    ByteBuffer src = drb.buffer();
                                    int remaining = src.remaining();
                                    if (remaining > requestLen) {
                                        failure = new IOException(
                                            "Storage returned [" + remaining + "] bytes for requested length [" + requestLen + "]"
                                        );
                                    } else {
                                        if (remaining > 0) {
                                            src.get(buffer, offset, remaining);
                                        }
                                        copied = remaining;
                                    }
                                }
                            } catch (Throwable t) {
                                // Never let an exception escape onResponse after taking ownership of drb,
                                // otherwise a provider catch block can double-release drb.
                                failure = t;
                            } finally {
                                try {
                                    drb.close();
                                } catch (Throwable closeFailure) {
                                    if (failure == null) {
                                        failure = closeFailure;
                                    } else {
                                        failure.addSuppressed(closeFailure);
                                    }
                                }
                            }
                            if (failure != null) {
                                op.future.completeExceptionally(failure);
                            } else if (copied != null) {
                                op.future.complete(copied);
                            }
                        }

                        @Override
                        public void onFailure(Exception e) {
                            op.future.completeExceptionally(e);
                        }
                    });
                } catch (Throwable t) {
                    op.cancel(t);
                    if (t instanceof IOException ioe) {
                        throw ioe;
                    }
                    if (t instanceof RuntimeException re) {
                        throw re;
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                    throw new IOException("Failed to start read on external source", t);
                }

                boolean cancelNow;
                synchronized (op.copyLock) {
                    cancelNow = op.cancelled;
                    if (cancelNow == false) {
                        op.handle = started;
                    }
                }
                if (cancelNow) {
                    try {
                        started.close();
                    } catch (Throwable closeFailure) {
                        logger.debug("Ignoring failure closing cancelled read handle", closeFailure);
                    }
                }

                try {
                    return op.future.get();
                } catch (InterruptedException e) {
                    Throwable closeFailure = op.cancel(e);
                    if (closeFailure != null) {
                        e.addSuppressed(closeFailure);
                    }
                    Thread.currentThread().interrupt();
                    InterruptedIOException interrupted = new InterruptedIOException("Interrupted while reading external source");
                    interrupted.initCause(e);
                    throw interrupted;
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof IOException ioe) {
                        throw ioe;
                    }
                    if (cause instanceof RuntimeException re) {
                        throw re;
                    }
                    if (cause instanceof Error err) {
                        throw err;
                    }
                    throw new IOException("Failed to read external source", cause);
                }
            } finally {
                synchronized (stateLock) {
                    inFlightReads.remove(op);
                }
            }
        }

        // --- InputStream ---

        @Override
        public int read() throws IOException {
            InputStream stream = ensureStreamOpen();
            int b = stream.read();
            if (b >= 0) {
                position++;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            InputStream stream = ensureStreamOpen();
            int bytesRead = stream.read(b, off, len);
            if (bytesRead > 0) {
                position += bytesRead;
            }
            return bytesRead;
        }

        @Override
        public long skip(long n) throws IOException {
            InputStream stream = ensureStreamOpen();
            long skipped = stream.skip(n);
            position += skipped;
            return skipped;
        }

        @Override
        public int available() throws IOException {
            InputStream stream = ensureStreamOpen();
            return stream.available();
        }

        @Override
        public void close() throws IOException {
            InputStream streamToClose;
            List<InFlightRead> opsToCancel;
            synchronized (stateLock) {
                if (closed) {
                    return;
                }
                closed = true;
                streamToClose = currentStream;
                currentStream = null;
                opsToCancel = new ArrayList<>(inFlightReads);
                inFlightReads.clear();
            }
            IOException closeFailure = new IOException("Stream closed");
            for (InFlightRead op : opsToCancel) {
                Throwable cancelErr = op.cancel(closeFailure);
                if (cancelErr != null) {
                    logger.debug("Ignoring failure closing in-flight read handle during stream close", cancelErr);
                }
            }
            if (streamToClose != null) {
                streamToClose.close();
            }
        }

        private void ensureOpen() throws IOException {
            synchronized (stateLock) {
                if (closed) {
                    throw new IOException("Stream is closed");
                }
            }
        }

        private InputStream ensureStreamOpen() throws IOException {
            while (true) {
                final long openPos;
                synchronized (stateLock) {
                    if (closed) {
                        throw new IOException("Stream is closed");
                    }
                    if (currentStream != null) {
                        return currentStream;
                    }
                    openPos = position;
                }
                // Open outside stateLock so concurrent close() can seal the stream and cancel in-flight
                // positional reads without waiting on a blocking newStream() call. A hung newStream()
                // itself is cancelled by the owner via StorageObject.close(), not here, because multiple
                // streams can share one StorageObject.
                InputStream opened = openPos == 0 ? storageObject.newStream() : storageObject.newStream(openPos, length - openPos);
                InputStream existing = null;
                boolean closeOpened = false;
                boolean streamClosed = false;
                synchronized (stateLock) {
                    if (closed) {
                        closeOpened = true;
                        streamClosed = true;
                    } else if (currentStream != null) {
                        closeOpened = true;
                        existing = currentStream;
                    } else if (position != openPos) {
                        closeOpened = true;
                    } else {
                        currentStream = opened;
                        streamStartPosition = openPos;
                        return opened;
                    }
                }
                if (closeOpened) {
                    opened.close();
                }
                if (streamClosed) {
                    throw new IOException("Stream is closed");
                }
                if (existing != null) {
                    return existing;
                }
            }
        }

        private void reopenStreamAt(long newPos) throws IOException {
            InputStream previous;
            synchronized (stateLock) {
                if (closed) {
                    throw new IOException("Stream is closed");
                }
                previous = currentStream;
                currentStream = null;
            }
            if (previous != null) {
                previous.close();
            }
            long remainingBytes = length - newPos;
            InputStream opened = storageObject.newStream(newPos, remainingBytes);
            boolean closeOpened = false;
            synchronized (stateLock) {
                if (closed) {
                    closeOpened = true;
                } else {
                    currentStream = opened;
                    streamStartPosition = newPos;
                    position = newPos;
                }
            }
            if (closeOpened) {
                opened.close();
                throw new IOException("Stream is closed");
            }
        }
    }
}
