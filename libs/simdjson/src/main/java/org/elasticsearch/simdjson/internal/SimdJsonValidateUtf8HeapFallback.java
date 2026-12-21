/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson.internal;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;

/**
 * JDK 21 {@code @Critical} fallback placeholder for {@link SimdJsonUtf8Library#validateUtf8}.
 *
 * <p>Native UTF-8 validation is disabled on JDK &lt; 22 so callers use the pure-Java scalar path
 * instead of allocating and copying into an untracked native {@code Arena} per call.
 */
public final class SimdJsonValidateUtf8HeapFallback {

    private SimdJsonValidateUtf8HeapFallback() {}

    public static boolean validateUtf8(MethodHandle mh, MemorySegment buf, int offset, int len) {
        throw new UnsupportedOperationException("simdjson UTF-8 validation requires JDK 22+ critical heap access");
    }
}
