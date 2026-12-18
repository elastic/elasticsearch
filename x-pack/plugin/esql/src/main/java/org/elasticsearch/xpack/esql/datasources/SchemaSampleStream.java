/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The stream a text schema sample reads.
 * <p>
 * Plain objects and stream-only compressed objects (gzip and the rest) are opened with a ranged
 * prefix of at most the sample byte budget. {@link #close()} drains that bounded body so the HTTP
 * connection can be reused. {@link #abort(InputStream)} makes the following {@code close()} drop
 * the body instead, for a typed header or a failed sample. Splittable codecs stay on
 * {@link StorageObject#newStream()}: their range API reads to the end of the object.
 */
public final class SchemaSampleStream extends InputStream {

    private static final Logger logger = LogManager.getLogger(SchemaSampleStream.class);

    /**
     * A stream wrapped around a schema sample, so {@link #abort} can reach the sample through the wrapper.
     * Skip-first-line hides the sample behind a pushback stream.
     */
    public interface Abortable {
        /** The next close drops the ranged body instead of draining it. */
        void abortSample();
    }

    private final InputStream decoded;
    private final RangedPrefixInputStream prefix;
    private final boolean decodedIsPrefix;
    private final AtomicBoolean aborted = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private SchemaSampleStream(InputStream decoded, RangedPrefixInputStream prefix, boolean decodedIsPrefix) {
        this.decoded = Objects.requireNonNull(decoded);
        this.prefix = Objects.requireNonNull(prefix);
        this.decodedIsPrefix = decodedIsPrefix;
    }

    /**
     * Opens a schema-sample stream. {@code maxBytes} is the reader's schema-sample byte budget.
     */
    public static InputStream open(StorageObject object, long maxBytes) throws IOException {
        Objects.requireNonNull(object);
        if (object instanceof DecompressingStorageObject decompressing && decompressing.streamOnlyCodec()) {
            return decompressing.openSchemaSample(maxBytes);
        }
        if (object instanceof DecompressingStorageObject) {
            return object.newStream();
        }
        RangedPrefixInputStream prefix = new RangedPrefixInputStream(object, maxBytes, () -> true);
        return new SchemaSampleStream(prefix, prefix, true);
    }

    /**
     * The next {@link #close()} drops the ranged body instead of draining it. Idempotent.
     * A stream this class did not open is left untouched; its own {@code close} still runs.
     */
    public static void abort(InputStream stream) {
        if (stream instanceof SchemaSampleStream sample) {
            sample.aborted.set(true);
            sample.prefix.seal();
        } else if (stream instanceof Abortable abortable) {
            abortable.abortSample();
        }
    }

    /**
     * Finishes a sample. {@code completed} drains the ranged body; otherwise the body is dropped.
     * A fault here is logged and not thrown: the sample, or the error that aborted it, is what the caller has.
     */
    public static void release(InputStream stream, boolean completed) {
        if (completed == false) {
            abort(stream);
        }
        try {
            stream.close();
        } catch (Exception e) {
            // IOException from the codec, or an unchecked transport error while discarding the tail.
            logger.debug("schema sample close failed", e);
        }
    }

    static SchemaSampleStream wrapping(InputStream decoded, RangedPrefixInputStream prefix) {
        return new SchemaSampleStream(decoded, prefix, false);
    }

    @Override
    public int read() throws IOException {
        return decoded.read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        return decoded.read(b, off, len);
    }

    @Override
    public void close() throws IOException {
        if (closed.compareAndSet(false, true) == false) {
            return;
        }
        prefix.seal();
        IOException primary = null;
        if (decodedIsPrefix == false) {
            try {
                decoded.close();
            } catch (IOException e) {
                primary = e;
            }
        }
        try {
            if (aborted.get()) {
                prefix.abort();
            } else {
                prefix.drainAndClose();
            }
        } catch (IOException e) {
            if (primary == null) {
                throw e;
            }
            primary.addSuppressed(e);
        }
        if (primary != null) {
            throw primary;
        }
    }
}
