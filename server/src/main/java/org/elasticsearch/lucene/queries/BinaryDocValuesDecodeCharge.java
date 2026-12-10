/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.ContextIndexSearcher.LeafCharger;

/**
 * Reserves, on the request circuit breaker, the decode buffer of a query that scans a field's binary
 * doc values. Such a query opens a decoder over the field and decompresses whole blocks into heap
 * arrays, so a query with thousands of clauses is rejected by the breaker instead of OOMing.
 */
public final class BinaryDocValuesDecodeCharge {

    static final String BREAKER_LABEL = "binary_doc_values_decode";

    private BinaryDocValuesDecodeCharge() {}

    /**
     * Reserves, with {@code charger}, the heap that decoding {@code values} can allocate on a leaf.
     * Call it after the reader is opened and before anything is decoded: the decode buffer is
     * allocated lazily on the first decode, so the reservation, and the breaker check that comes
     * with it, happens first. Every clause of a large disjunction reserves its own buffer, so the
     * breaker trips while the buffers of the other clauses are still unallocated. Sizing from the
     * reader that will do the decoding avoids opening a second one just to ask.
     *
     * <p>The reservation is released when the leaf finishes; see
     * {@link ContextIndexSearcher#getLeafCharger}.
     */
    public static void charge(LeafCharger charger, LeafReaderContext ctx, BinaryDocValues values) {
        final long reported = values instanceof BlockLoader.OptionalDecodeMemoryUsageEstimator hint ? hint.maxDecodeBytes() : -1L;
        charge(charger, ctx, reported);
    }

    /**
     * As {@link #charge(LeafCharger, LeafReaderContext, BinaryDocValues)}, for a reader that reports
     * its own {@code maxDecodeBytes}. A negative value means it has no estimate, and a default size
     * is reserved instead.
     */
    public static void charge(LeafCharger charger, LeafReaderContext ctx, long maxDecodeBytes) {
        charger.charge(ctx, maxDecodeBytes >= 0 ? maxDecodeBytes : TrackingBinaryDocValues.ESTIMATED_SIZE, BREAKER_LABEL);
    }
}
