/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.blockloader.docvalues.tracking;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.columnar.ScanBudget;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.internal.ContextIndexSearcher.LeafCharger;

import java.io.IOException;

/**
 * Wraps a {@link BinaryDocValues}, reserving some space in a {@link CircuitBreaker}
 * while it is live.
 */
public record TrackingBinaryDocValues(CircuitBreaker breaker, BinaryDocValues docValues) implements Releasable {
    /**
     * Circuit breaker space reserved for each reader. Measured in heap dumps
     * around from 1.5kb. This is an intentional overestimate.
     */
    public static final long ESTIMATED_SIZE = ByteSizeValue.ofKb(3).getBytes();

    /**
     * The estimate for a binary doc-values reader that cannot report its own, as a
     * {@link BytesChargeable}.
     */
    public static final BytesChargeable ESTIMATE = () -> ESTIMATED_SIZE;

    /**
     * The breaker label under which queries that scan binary doc-values reserve the heap their
     * reader decodes into.
     */
    public static final String DECODE_BREAKER_LABEL = "binary_doc_values_decode";

    /**
     * A ScanBudget for binary doc values, using a memory charge from the values themselves
     * if it implements BytesChargeable, or an estimate of 3Kb otherwise.
     */
    public static final ScanBudget SCAN_BUDGET = searcher -> {
        final LeafCharger charger = ContextIndexSearcher.getLeafCharger(searcher);
        return (leaf, values) -> charger.charge(
            leaf,
            values instanceof BytesChargeable chargeable ? chargeable : ESTIMATE,
            DECODE_BREAKER_LABEL
        );
    };

    public static TrackingBinaryDocValues get(CircuitBreaker breaker, LeafReaderContext context, String fieldName) throws IOException {
        return get(breaker, context, ctx -> ctx.reader().getBinaryDocValues(fieldName));
    }

    public static TrackingBinaryDocValues get(
        CircuitBreaker breaker,
        LeafReaderContext context,
        IOFunction<LeafReaderContext, BinaryDocValues> supplier
    ) throws IOException {
        breaker.addEstimateBytesAndMaybeBreak(ESTIMATED_SIZE, "load blocks");
        TrackingBinaryDocValues result = null;
        try {
            BinaryDocValues docValues = supplier.apply(context);
            if (docValues == null) {
                return null;
            }
            result = new TrackingBinaryDocValues(breaker, docValues);
            return result;
        } finally {
            if (result == null) {
                breaker.addWithoutBreaking(-ESTIMATED_SIZE);
            }
        }
    }

    @Override
    public void close() {
        breaker.addWithoutBreaking(-ESTIMATED_SIZE);
    }
}
