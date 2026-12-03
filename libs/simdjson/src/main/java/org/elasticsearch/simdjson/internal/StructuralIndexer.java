/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson.internal;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.simdjson.JsonParsingException.Reason;
import org.elasticsearch.simdjson.internal.parsers.BitIndexes;
import org.elasticsearch.simdjson.internal.parsers.CharacterUtils;

import java.lang.foreign.MemorySegment;
import java.lang.ref.Cleaner;
import java.util.Objects;

/**
 * Delegates stage 1 structural indexing to the native simdjson C++ library,
 * loaded through {@link SimdJsonNativeSupport}.
 *
 * <p> Each instance holds a native context ({@code simdjson_stage1_ctx*}) that is reused across
 * calls. Instances are <strong>not thread-safe</strong> - each thread should own its own
 * instance.
 *
 * <p>The native context is freed by {@link #close()}. A {@link Cleaner} provides a backstop so
 * that an instance which becomes unreachable without being closed does not leak native memory.
 */
public final class StructuralIndexer implements AutoCloseable {

    private static final Logger logger = LogManager.getLogger(StructuralIndexer.class);

    private static final SimdJsonLibrary LIB = SimdJsonNativeSupport.library();

    private static final Cleaner CLEANER = Cleaner.create();

    /** True when the native simdjson C++ library is loaded and available. */
    public static boolean available() {
        return LIB != null;
    }

    private final MemorySegment ctx;
    private final Cleaner.Cleanable cleanable;
    private final int[] outCount = new int[1];
    private boolean closed;

    public StructuralIndexer(int initialCapacity) {
        Objects.requireNonNull(LIB, "Native simdjson is not available");
        MemorySegment created = checkNonNull(LIB.create(initialCapacity));
        this.ctx = created;
        // The cleanup action must not capture `this`, otherwise this instance stays strongly
        // reachable from the Cleaner and the context is never freed.
        this.cleanable = CLEANER.register(this, () -> LIB.destroy(created));
    }

    /**
     * Runs native stage 1 over {@code buffer[0..len)} and writes the resulting structural
     * indices directly into {@code bitIndexes}.
     *
     * @throws JsonParsingException on invalid UTF-8 or other structural errors detected by simdjson
     */
    public void index(byte[] buffer, int len, BitIndexes bitIndexes) {
        index(buffer, 0, len, bitIndexes);
    }

    /**
     * Runs native stage 1 over {@code buffer[offset..offset+len)} and writes structural
     * indices into {@code bitIndexes}. The indices are absolute positions within
     * {@code buffer} (i.e. they include {@code offset}).
     *
     * @throws JsonParsingException on invalid UTF-8 or other structural errors detected by simdjson
     * @throws IllegalStateException if this indexer has been closed
     */
    public void index(byte[] buffer, int offset, int len, BitIndexes bitIndexes) {
        ensureOpen();
        Objects.checkFromIndexSize(offset, len, buffer.length);
        bitIndexes.ensureCapacity(len + 1);
        bitIndexes.reset();

        int[] rawIndexes = bitIndexes.rawIndexes();
        int err = LIB.stage1(
            ctx,
            MemorySegment.ofArray(buffer),
            offset,
            len,
            MemorySegment.ofArray(rawIndexes),
            rawIndexes.length,
            MemorySegment.ofArray(outCount)
        );
        if (err != 0) {
            // A '"' inside a comment can unbalance the strings stage 1 tracks, so any '/' may be a comment behind the failure.
            Reason reason = CharacterUtils.contains(buffer, offset, len, (byte) '/') ? Reason.COMMENT : Reason.MALFORMED;
            throw new JsonParsingException(reason, "Native simdjson stage 1 failed: " + readErrorMessage(err));
        }
        int count = outCount[0];
        bitIndexes.setWriteIdx(count);
    }

    private static String readErrorMessage(int err) {
        String msg = LIB.errorMessage(err);
        return msg != null ? msg : "unknown error (code " + err + ")";
    }

    /** Frees the native context. Idempotent. */
    @Override
    public void close() {
        closed = true;
        cleanable.clean();
    }

    static MemorySegment checkNonNull(MemorySegment segment) {
        if (segment.equals(MemorySegment.NULL)) {
            throw new IllegalStateException("Native simdjson_stage1_create returned null");
        }
        return segment;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("indexer is closed");
        }
    }
}
