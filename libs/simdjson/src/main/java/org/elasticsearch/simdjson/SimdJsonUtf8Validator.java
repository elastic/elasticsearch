/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson;

import org.elasticsearch.core.Booleans;
import org.elasticsearch.foreign.LibraryProvider;
import org.elasticsearch.simdjson.internal.SimdJsonUtf8Library;

import java.lang.foreign.MemorySegment;
import java.util.Objects;

/**
 * Exposes {@code simdjson::validate_utf8} over heap {@code byte[]} arrays via Panama FFM
 * {@code Linker.Option.critical(true)} (zero copy on JDK 22+).
 *
 * <p>Disabled on JDK &lt; 22 where heap pinning is unavailable, and degrades cleanly to
 * {@link #isSupported()} returning {@code false} if {@code libsimdjson} is missing or lacks
 * {@code es_simdjson_validate_utf8}. Large slices are validated in chunks of at most
 * {@value #MAX_CRITICAL_CHUNK_BYTES} bytes so no single {@code @Critical} call pins heap memory
 * across an unbounded scan.
 */
public final class SimdJsonUtf8Validator {

    private static final String ENABLE_SIMD_JSON_LIBRARY = "org.elasticsearch.simdjson.enableSimdJsonLibrary";

    /** Maximum slice validated per {@code @Critical} call (~20 us worst-case on non-ASCII). */
    static final int MAX_CRITICAL_CHUNK_BYTES = 256 * 1024;

    private static final SimdJsonUtf8Library LIB;
    private static final String ACTIVE_IMPL;

    static {
        SimdJsonUtf8Library loaded = null;
        String impl = "unavailable";
        if (Runtime.version().feature() >= 22 && Booleans.parseBoolean(System.getProperty(ENABLE_SIMD_JSON_LIBRARY), true)) {
            try {
                SimdJsonUtf8Library candidate = LibraryProvider.lookupLibrary(SimdJsonUtf8Library.class);
                // Initialize simdjson's backend outside @Critical calls and reject "unsupported"
                // (e.g. when SIMDJSON_FORCE_IMPLEMENTATION names an absent backend).
                String candidateImpl = candidate.activeImplementation();
                if (candidateImpl != null && "unsupported".equals(candidateImpl) == false) {
                    loaded = candidate;
                    impl = candidateImpl;
                }
            } catch (UnsatisfiedLinkError | ExceptionInInitializerError | NoClassDefFoundError | Exception e) {
                // Degrade cleanly to the scalar Java path.
            }
        }
        LIB = loaded;
        ACTIVE_IMPL = impl;
    }

    private SimdJsonUtf8Validator() {}

    public static boolean isSupported() {
        return LIB != null;
    }

    public static String activeImplementation() {
        return ACTIVE_IMPL;
    }

    public static boolean isWellFormed(byte[] bytes, int off, int len) {
        Objects.checkFromIndexSize(off, len, bytes.length);
        if (len == 0) {
            return true;
        }
        MemorySegment segment = MemorySegment.ofArray(bytes);
        int pos = off;
        int end = off + len;
        while (end - pos > MAX_CRITICAL_CHUNK_BYTES) {
            int chunkEnd = pos + MAX_CRITICAL_CHUNK_BYTES;
            // Step back up to 3 bytes to avoid splitting a valid 2-, 3-, or 4-byte sequence.
            int minChunkEnd = chunkEnd - 3;
            while (chunkEnd > minChunkEnd && (bytes[chunkEnd] & 0xC0) == 0x80) {
                chunkEnd--;
            }
            if ((bytes[chunkEnd] & 0xC0) == 0x80 || chunkEnd == pos) {
                return false;
            }
            if (LIB.validateUtf8(segment, pos, chunkEnd - pos) == false) {
                return false;
            }
            pos = chunkEnd;
        }
        return LIB.validateUtf8(segment, pos, end - pos);
    }

    public static boolean isPackedWellFormed(byte[] packed, int off, int len, int[] exclusiveEnds, int count) {
        if (len == 0) {
            return true;
        }
        if (isWellFormed(packed, off, len) == false) {
            return false;
        }
        int start = off;
        for (int i = 0; i < count; i++) {
            int end = off + exclusiveEnds[i];
            if (end > start && (packed[start] & 0xC0) == 0x80) {
                return false;
            }
            start = end;
        }
        return true;
    }
}
