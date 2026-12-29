/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson.internal;

import org.elasticsearch.foreign.Critical;
import org.elasticsearch.foreign.Function;
import org.elasticsearch.foreign.LibrarySpecification;
import org.elasticsearch.foreign.Platform;
import org.elasticsearch.foreign.SlicedSegment;

import java.lang.foreign.MemorySegment;

/**
 * Separate FFM binding for {@code es_simdjson_validate_utf8} so an older {@code libsimdjson}
 * binary lacking these symbols does not prevent {@link SimdJsonLibrary} stage 1 loading.
 */
@LibrarySpecification(name = "simdjson", unavailableOn = { Platform.DARWIN_X64 })
public interface SimdJsonUtf8Library {

    /**
     * Validates {@code buf[offset..offset+len)} as well-formed UTF-8 using simdjson's active SIMD
     * backend. Accepts heap-backed segments via {@code Linker.Option.critical(true)} on JDK 22+
     * (zero copy); stages on JDK 21 via {@link SimdJsonValidateUtf8HeapFallback}.
     */
    @Function("es_simdjson_validate_utf8")
    @Critical(fallbackAdapter = SimdJsonValidateUtf8HeapFallback.class)
    boolean validateUtf8(@SlicedSegment(offsetParam = "offset", sizeParam = "len") MemorySegment buf, int offset, int len);

    /** Returns the active simdjson SIMD implementation name (e.g. {@code "arm64"}, {@code "icelake"}). */
    @Function("es_simdjson_active_impl")
    String activeImplementation();
}
