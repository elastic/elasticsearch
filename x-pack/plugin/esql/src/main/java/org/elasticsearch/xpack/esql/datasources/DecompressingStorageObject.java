/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStats;
import org.elasticsearch.xpack.esql.datasources.spi.DiskCacheStatsCounters;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.IndexedDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.SplittableDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Wraps a {@link StorageObject} and decompresses its stream via a {@link DecompressionCodec}.
 * Used for compound extensions like .csv.gz or .ndjson.gz.
 *
 * <p>Stream-only codecs (gzip, zstd) do not support random access. {@link #newStream(long, long)}
 * and {@link #length()} throw {@link UnsupportedOperationException}.
 *
 * <p>When the codec is a {@link SplittableDecompressionCodec}, {@link #newStream(long, long)}
 * delegates to {@link SplittableDecompressionCodec#decompressRange} to support block-aligned
 * split decompression.
 */
final class DecompressingStorageObject implements StorageObject {

    private static final Logger logger = LogManager.getLogger(DecompressingStorageObject.class);

    /**
     * Upper bound on leftover GET bytes that a provider {@code close()} still drains so the HTTP
     * connection returns to the pool, and on the raw bytes {@link DecompressedStream} reads past the
     * decoder's end-of-stream so the provider sees the end of the body (plus one byte to tell a longer
     * tail apart). A larger leftover is aborted instead. Matches Hadoop S3A readahead and the gzip
     * codec's raw read buffer: a well-formed object has nothing left, so the decoder drain only
     * bounds the tail of a malformed one. Keep in sync with {@code TransientTypingInputStream}
     * (different package; that class cannot import this package-private field).
     */
    static final int MAX_TRAILING_DRAIN_BYTES = 64 * 1024;

    /** Size of each read {@link DecompressedStream} makes while reading past the decoder's end-of-stream. */
    static final int TRAILING_DRAIN_CHUNK_BYTES = 8192;

    private final StorageObject delegate;
    private final DecompressionCodec codec;
    /** Raw GET opened by {@link #newStream} before the decompressed wrapper is returned. */
    private final AtomicReference<InputStream> inFlightRaw = new AtomicReference<>();
    /** Set by {@link #close()}; a racing {@link #newStream} must drop the raw GET. */
    private final AtomicBoolean closed = new AtomicBoolean();
    @Nullable
    private final CircuitBreaker breaker;
    private final int maxDecompressionRatio;

    DecompressingStorageObject(StorageObject delegate, DecompressionCodec codec) {
        this(delegate, codec, null, 0);
    }

    DecompressingStorageObject(StorageObject delegate, DecompressionCodec codec, @Nullable CircuitBreaker breaker) {
        this(delegate, codec, breaker, 0);
    }

    DecompressingStorageObject(
        StorageObject delegate,
        DecompressionCodec codec,
        @Nullable CircuitBreaker breaker,
        int maxDecompressionRatio
    ) {
        Check.notNull(delegate, "delegate cannot be null");
        Check.notNull(codec, "codec cannot be null");
        this.delegate = delegate;
        this.codec = codec;
        this.breaker = breaker;
        this.maxDecompressionRatio = maxDecompressionRatio;
    }

    @Override
    public InputStream newStream() throws IOException {
        if (codec instanceof SplittableDecompressionCodec splittable && delegate instanceof RangeStorageObject range) {
            return splittable.decompressRange(range.rawDelegate(), range.offset(), range.offset() + range.length());
        }
        InputStream raw = delegate.newStream();
        inFlightRaw.set(raw);
        if (closed.get()) {
            inFlightRaw.compareAndSet(raw, null);
            try {
                raw.close();
            } catch (IOException e) {
                throw new IOException("read cancelled", e);
            }
            throw new IOException("read cancelled");
        }
        try {
            // Wrap raw in an uncloseable filter before handing it to the codec. The decompressor
            // (e.g. GZIPInputStream) cascades close() to the underlying stream; on providers like
            // S3 that drains the full response body to recycle the connection. Hiding close() from
            // the codec lets us release its inflate buffers separately from the raw stream, so
            // abortStream() below can route the abort to the raw stream without a drain.
            UncloseableInputStream rawToCodec = new UncloseableInputStream(raw);
            InputStream decompressed = codec.decompress(rawToCodec, breaker);
            InputStream guarded = maxDecompressionRatio > 0
                ? new LimitGuardInputStream(
                    decompressed,
                    delegate.knownLength(),
                    rawToCodec,
                    maxDecompressionRatio,
                    codec.name(),
                    delegate.path()
                )
                : decompressed;
            return new DecompressedStream(guarded, raw, delegate, codec.name());
        } catch (IOException | RuntimeException e) {
            try {
                raw.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        } finally {
            inFlightRaw.compareAndSet(raw, null);
        }
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        if (codec instanceof IndexedDecompressionCodec indexed) {
            return indexed.decompressFrame(delegate, position, length);
        }
        if (codec instanceof SplittableDecompressionCodec splittable) {
            return splittable.decompressRange(delegate, position, position + length);
        }
        throw new UnsupportedOperationException(
            "Stream-only compression ("
                + codec.name()
                + ") does not support random access; use formats that read sequentially (e.g. CSV, NDJSON)"
        );
    }

    /** Gzip, zstd, lz4, brotli, snappy. bzip2 is splittable and keeps {@link #newStream()}. */
    boolean streamOnlyCodec() {
        return codec instanceof SplittableDecompressionCodec == false && codec instanceof IndexedDecompressionCodec == false;
    }

    /**
     * Schema-sample open: a ranged prefix of the compressed object, decompressed from offset 0.
     * {@link SchemaSampleStream#close()} drains the current compressed range; it does not inflate the tail.
     */
    InputStream openSchemaSample(long maxBytes) throws IOException {
        if (closed.get()) {
            throw new IOException("read cancelled");
        }
        RangedPrefixInputStream prefix = new RangedPrefixInputStream(delegate, maxBytes, () -> closed.get() == false);
        try {
            UncloseableInputStream rawToCodec = new UncloseableInputStream(prefix);
            InputStream decompressed = codec.decompress(rawToCodec, breaker);
            InputStream guarded = maxDecompressionRatio > 0
                ? new LimitGuardInputStream(
                    decompressed,
                    delegate.knownLength(),
                    rawToCodec,
                    maxDecompressionRatio,
                    codec.name(),
                    delegate.path()
                )
                : decompressed;
            return SchemaSampleStream.wrapping(guarded, prefix);
        } catch (IOException | RuntimeException e) {
            try {
                prefix.abort();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    @Override
    public long length() throws IOException {
        throw new UnsupportedOperationException("Decompressed length is unknown for stream-only compression (" + codec.name() + ")");
    }

    @Override
    public long lengthForFooterCacheKey() throws IOException {
        return delegate.lengthForFooterCacheKey();
    }

    @Override
    public long knownLength() {
        // Decompressed size is not the compressed listing/GET length; leave it unknown so a
        // later "forward every SPI default" pass cannot treat the compressed size as expected EOF.
        return READ_TO_END;
    }

    /**
     * Compressed delegate size when already known, else {@link StorageObject#READ_TO_END}.
     * Streaming fill-buffer hint only — not decompressed EOF and not a substitute for {@link #knownLength()}.
     */
    long delegateKnownLength() {
        return delegate.knownLength();
    }

    @Override
    public String contentGeneration() {
        return delegate.contentGeneration();
    }

    @Override
    public String version() {
        return delegate.version();
    }

    @Override
    public String probedVersion() {
        return delegate.probedVersion();
    }

    @Override
    public Instant lastModified() throws IOException {
        return delegate.lastModified();
    }

    @Override
    public boolean exists() throws IOException {
        return delegate.exists();
    }

    @Override
    public StoragePath path() {
        return delegate.path();
    }

    @Override
    public StorageObjectMetrics metrics() {
        return delegate.metrics();
    }

    @Override
    public DiskCacheStats diskCacheStats() {
        return delegate.diskCacheStats();
    }

    @Override
    public boolean attachDiskCacheStats(DiskCacheStatsCounters target) {
        return delegate.attachDiskCacheStats(target);
    }

    @Override
    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        delegate.attachMetrics(metrics, scheme);
    }

    @Override
    public StorageIdentity storageIdentity() {
        return delegate.storageIdentity();
    }

    @Override
    public void close() throws IOException {
        closed.set(true);
        // Abort the GET first. gzip header init can be parked in raw.read() with leftover
        // ≤64 KiB; closing that body would drain the stalled socket and delay the abort.
        try {
            delegate.close();
        } finally {
            InputStream raw = inFlightRaw.getAndSet(null);
            if (raw != null) {
                raw.close();
            }
        }
    }

    /**
     * Aborts the raw GET without closing the decoder. Parse close runs on a different thread
     * than the segmentator {@code read()}; closing gzip/zstd from that thread is a use-after-free.
     * The segmentator's {@code close()}/{@link #abortStream} then releases the decoder on the
     * thread that owns it. Does not claim {@link DecompressedStream}'s closed CAS.
     */
    void abortTransport(InputStream stream) throws IOException {
        if (isDecompressedStream(stream)) {
            abortRawTransport(stream);
            return;
        }
        abortStream(stream);
    }

    /** True when {@code stream} is this class's decoder wrapper. Parse close must not {@code close()} it. */
    static boolean isDecompressedStream(InputStream stream) {
        return stream instanceof DecompressedStream;
    }

    /**
     * Abort the raw GET of a {@link DecompressedStream} without closing the decoder. No-op when
     * {@code stream} is not that wrapper. Safe when parse close has no {@link StorageObject}: the
     * wrapper still owns the raw stream.
     */
    static void abortRawTransport(InputStream stream) throws IOException {
        if (stream instanceof DecompressedStream ds) {
            ds.abortRawOnly();
        }
    }

    /**
     * Bundles the decompressed stream with the raw delegate stream it was built from so
     * {@link #close()} can close the raw stream — the leaf decides drain vs drop.
     * <p>
     * Release always ends with close of the raw GET, but what that close does depends on how the
     * read ended:
     * <ul>
     *   <li>Stopped early (LIMIT, cancellation, schema sample, error): the raw body still has unread
     *   bytes. Gzip/zstd/lz4/brotli text files are one whole-object GET, so discarding the connection
     *   is cheaper than draining them.</li>
     *   <li>Read to the decoder's end-of-stream: the raw body is (normally) exhausted, but whether the
     *   provider has seen its end depends on the decoder. Zstd and the gzip codec (which does not use the JDK
     *   {@code GZIPInputStream}, see elastic/esql-planning#2121) read their input until {@code -1}. A decoder that
     *   stops without that read leaves Apache HttpClient holding the connection, and the abort would destroy it.
     *   Reading raw to its end first (bounded by {@link #MAX_TRAILING_DRAIN_BYTES}) returns the connection to the
     *   pool and turns the abort into a no-op for any decoder, so do not drop it because the gzip and zstd tests
     *   pass without it.</li>
     * </ul>
     * Idempotent with {@link DecompressedStream#close()}.
     */
    private static final class DecompressedStream extends FilterInputStream {
        private final InputStream raw;
        private final StorageObject rawOwner;
        private final String codecName;
        private final AtomicBoolean closed = new AtomicBoolean();
        /**
         * Set when the decoder returns {@code -1}. Volatile because release can run on a different thread
         * (operator close) than the reader. Reads that bypass the overrides below leave it unset, which falls
         * back to a plain abort.
         */
        private volatile boolean decoderEof;

        DecompressedStream(InputStream decompressed, InputStream raw, StorageObject rawOwner, String codecName) {
            super(decompressed);
            this.raw = raw;
            this.rawOwner = rawOwner;
            this.codecName = codecName;
        }

        @Override
        public int read() throws IOException {
            int b = in.read();
            if (b == -1) {
                decoderEof = true;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            if (n == -1) {
                decoderEof = true;
            }
            return n;
        }

        InputStream decompressed() {
            return in;
        }

        InputStream raw() {
            return raw;
        }

        @Override
        public void close() throws IOException {
            releaseRaw(rawOwner);
        }

        /**
         * Aborts the raw GET without closing the decoder or claiming {@link #closed}. Safe to
         * call from parse close while the segmentator is still in {@code in.read()}.
         */
        void abortRawOnly() throws IOException {
            rawOwner.abortStream(raw);
        }

        /**
         * Closes the codec then aborts {@code raw} through {@code owner}. No-op after the first
         * successful call so {@code close()} and {@code abortStream} are interchangeable.
         */
        void releaseRaw(StorageObject owner) throws IOException {
            if (closed.compareAndSet(false, true) == false) {
                return;
            }
            Exception primary = null;
            try {
                in.close();
            } catch (Exception e) {
                // RuntimeException from the codec must not skip abort: closed is already true, so a
                // later close/abortStream cannot recover the raw GET.
                primary = e;
            }
            if (primary == null && decoderEof) {
                drainTrailingRawBytes(owner);
            }
            try {
                // Unconditional: after a drain that reached the end of the body the provider has already
                // pooled the connection and this is a no-op; otherwise it discards the connection.
                raw.close();
            } catch (Exception e) {
                if (primary == null) {
                    if (e instanceof IOException ioe) {
                        throw ioe;
                    }
                    throw e;
                }
                primary.addSuppressed(e);
            }
            if (primary == null) {
                return;
            }
            if (primary instanceof IOException ioe) {
                throw ioe;
            }
            if (primary instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IOException(primary);
        }

        /**
         * Reads {@code raw} to its end, up to {@link #MAX_TRAILING_DRAIN_BYTES}, so providers that recycle a
         * connection only on an end-of-body read (S3 via Apache HttpClient) can pool it. After a complete
         * decode this is a single read returning {@code -1} with no network I/O. When the body really has
         * undecoded bytes left (a malformed tail), this blocks {@code close()} until up to
         * {@code MAX_TRAILING_DRAIN_BYTES + 1} bytes have been read, in as many socket reads as the network
         * delivers them, each bounded by the provider's read timeout; that is accepted as the price of pooling
         * the common, well-formed case. Runs after {@code closed} is set, so a concurrent release (a cancelling
         * {@code abortStream} from another thread) returns at once and cancellation waits for this read to end.
         * Best effort: the logical read already succeeded, so a failure here only leaves the connection to the
         * abort that follows. Reads past the retry layer's resume (see {@link ResumeBypassingStorageObject}):
         * a fault here must fall through to the abort, not sleep through a backoff and re-open a GET inside
         * {@code close()}. Relies on the decoder not reading {@code raw} again after reporting end-of-stream.
         */
        private void drainTrailingRawBytes(StorageObject owner) {
            InputStream body = ResumeBypassingStorageObject.withoutResume(rawOwner, raw);
            byte[] scratch = new byte[TRAILING_DRAIN_CHUNK_BYTES];
            long trailing = 0;
            try {
                while (trailing <= MAX_TRAILING_DRAIN_BYTES) {
                    // One byte past the cap is enough to tell "more than the cap" from "exactly the cap".
                    int len = (int) Math.min(scratch.length, MAX_TRAILING_DRAIN_BYTES + 1 - trailing);
                    int n = body.read(scratch, 0, len);
                    if (n == -1) {
                        break;
                    }
                    trailing += n;
                }
            } catch (IOException | RuntimeException e) {
                logger.debug(() -> Strings.format("failed to read [%s] to its end after decompression; aborting", rawOwner.path()), e);
                return;
            } catch (Error e) {
                // The drain is best effort, but an Error must not skip the abort: the raw stream would never be
                // closed and its concurrency permit would never be released.
                try {
                    raw.close();
                } catch (Exception abortFailure) {
                    e.addSuppressed(abortFailure);
                }
                throw e;
            }
            if (trailing > 0) {
                // Bytes after the decoder's end-of-stream are not decoded. The gzip codec rejects them itself (apart
                // from zero padding), so this is reached by codecs that do not read their input to its end.
                logger.debug(
                    "[{}] has [{}]{} undecoded bytes after the [{}] decoder's end of stream",
                    rawOwner.path(),
                    trailing,
                    trailing > MAX_TRAILING_DRAIN_BYTES ? " or more" : "",
                    codecName
                );
            }
        }
    }

    /**
     * Fails with {@link ExternalClientException} (HTTP 400) once decompressed bytes exceed
     * {@code compressedSize * maxRatio}. Uses a 1 MiB initial threshold to defer the
     * multiplication until needed. When the object size is unknown up front, falls back to
     * the compressed bytes consumed so far (counted by {@link UncloseableInputStream}).
     */
    private static final class LimitGuardInputStream extends FilterInputStream {
        private static final long INITIAL_LIMIT = 1L << 20; // 1 MiB

        private final long compressedSize;
        private final UncloseableInputStream raw;
        private final int maxRatio;
        private final String settingKey;
        private final StoragePath path;
        private long decompressedRead = 0;
        private long limit = INITIAL_LIMIT;

        LimitGuardInputStream(
            InputStream decompressed,
            long compressedSize,
            UncloseableInputStream raw,
            int maxRatio,
            String codecName,
            StoragePath path
        ) {
            super(decompressed);
            Check.isTrue(maxRatio > 0, "LimitGuardInputStream requires a positive ratio; use the plain stream for unlimited decompression");
            this.compressedSize = compressedSize;
            this.raw = raw;
            this.maxRatio = maxRatio;
            this.settingKey = "zstd".equals(codecName)
                ? ExternalSourceSettings.MAX_DECOMPRESSION_RATIO_ZSTD.getKey()
                : ExternalSourceSettings.MAX_DECOMPRESSION_RATIO.getKey();
            this.path = path;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b != -1) {
                decompressedRead++;
                checkLimit();
            }
            return b;
        }

        @Override
        public int read(byte[] buf, int off, int len) throws IOException {
            int n = super.read(buf, off, len);
            if (n > 0) {
                decompressedRead += n;
                checkLimit();
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = super.skip(n);
            if (skipped > 0) {
                decompressedRead += skipped;
            }
            return skipped;
        }

        private void checkLimit() {
            if (decompressedRead > limit) {
                long effective = compressedSize > 0 ? compressedSize : raw.bytesRead();
                if (effective <= 0) {
                    // Unreachable: a codec cannot produce output without first consuming compressed
                    // input through UncloseableInputStream, so raw.bytesRead() is always > 0 here.
                    throw new IllegalStateException("codec produced output before reading any compressed input");
                }
                limit = effective * maxRatio;
                if (decompressedRead > limit) {
                    ExternalClientException ex = new ExternalClientException(
                        ExternalException.Condition.MALFORMED_DATA,
                        path,
                        "decompression-limit",
                        ""
                    );
                    ex.setDetail(
                        String.format(
                            java.util.Locale.ROOT,
                            "decompressed %d bytes, limit is %d bytes (ratio limit %d:1 × compressed bytes); "
                                + "reduce the object's compression ratio or set [%s] to a higher value or 0 to disable",
                            decompressedRead,
                            limit,
                            maxRatio,
                            settingKey
                        )
                    );
                    throw ex;
                }
            }
        }
    }

    /**
     * Hides {@link InputStream#close()} from the wrapped stream so callers (here, the
     * decompressor) cannot cascade their close into the underlying connection. The owner of
     * the wrapped stream is responsible for closing or aborting it explicitly.
     * <p>
     * JDK stream codecs call {@code Inflater.end()} (or equivalent native-handle cleanup)
     * on their own {@code close()} <em>before</em> delegating to the wrapped stream — e.g.
     * {@code InflaterInputStream.close()} ends the {@code Inflater} and only then calls
     * {@code in.close()}. Because the underlying {@code close()} here is a no-op, codec
     * cleanup still runs; only connection release is deferred to the owner via
     * {@link DecompressedStream#close()}.
     * <p>
     * Also counts the compressed bytes the codec consumes, which {@link LimitGuardInputStream}
     * uses when the object's size is not known up front.
     */
    private static final class UncloseableInputStream extends FilterInputStream {
        private long bytesRead = 0;

        UncloseableInputStream(InputStream in) {
            super(in);
        }

        long bytesRead() {
            return bytesRead;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b != -1) {
                bytesRead++;
            }
            return b;
        }

        @Override
        public int read(byte[] buf, int off, int len) throws IOException {
            int n = super.read(buf, off, len);
            if (n > 0) {
                bytesRead += n;
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = super.skip(n);
            bytesRead += skipped;
            return skipped;
        }

        @Override
        public void close() {
            // intentionally a no-op; outer code closes or aborts the wrapped stream directly
        }
    }
}
