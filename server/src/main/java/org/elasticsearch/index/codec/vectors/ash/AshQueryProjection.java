/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.store.ShardCodecState;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The part of an {@link AshProjectionMatrix} that searches need: W^T quantized to int8, each row (one projected dimension)
 * with its own scale, which is all {@link #projectQuery} uses. A reader keeps this rather than the float W^T, which only
 * writers and merges need, so a segment's projection costs one byte per entry of W on the heap rather than four.
 */
public final class AshQueryProjection implements Accountable {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AshQueryProjection.class) + RamUsageEstimator
        .shallowSizeOfInstance(UUID.class) + RamUsageEstimator.shallowSizeOfInstance(AtomicInteger.class);

    private final UUID id;
    private final int originalDim;
    private final int nDims;
    // the quantized rows of W^T, row-major (nDims x originalDim)
    private final byte[] values;
    // the scale that maps each quantized row back to W^T
    private final float[] rowScales;
    // SeededProjections shares a single object across the JVM. Count retaining shards, not readers or fields.
    private final AtomicInteger retainingShards = new AtomicInteger();

    AshQueryProjection(UUID id, int originalDim, int nDims, byte[] values, float[] rowScales) {
        if (values.length != originalDim * nDims || rowScales.length != nDims) {
            throw new IllegalArgumentException("quantized W^T does not have the shape [" + nDims + "x" + originalDim + "]");
        }
        this.id = Objects.requireNonNull(id);
        this.originalDim = originalDim;
        this.nDims = nDims;
        this.values = values;
        this.rowScales = rowScales;
    }

    /** Quantizes the given W^T, row-major (nDims x originalDim). */
    static AshQueryProjection quantize(UUID id, float[] wT, int originalDim, int nDims) {
        return quantize(id, originalDim, nDims, (j, row) -> System.arraycopy(wT, j * originalDim, row, 0, originalDim));
    }

    /**
     * Quantizes W^T row by row, as {@code readRow} supplies its rows in order, so that the float W^T need not be held in
     * memory: {@code readRow} fills the given buffer with the row of the given index.
     */
    static <E extends Exception> AshQueryProjection quantize(UUID id, int originalDim, int nDims, RowReader<E> readRow) throws E {
        byte[] values = new byte[originalDim * nDims];
        float[] rowScales = new float[nDims];
        float[] row = new float[originalDim];
        for (int j = 0; j < nDims; j++) {
            readRow.read(j, row);
            rowScales[j] = AshUtils.quantizeInt8(row, 0, originalDim, values, j * originalDim);
        }
        return new AshQueryProjection(id, originalDim, nDims, values, rowScales);
    }

    /** Fills {@code buffer} with the row of W^T of the given index. */
    @FunctionalInterface
    interface RowReader<E extends Exception> {
        void read(int row, float[] buffer) throws E;
    }

    @Override
    public long ramBytesUsed() {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(values) + RamUsageEstimator.sizeOf(rowScales);
    }

    /**
     * Accounts for the projections retained by one reader and its merge instances. Only successful first loads
     * and reader closes take the shard lock. Collecting stats never opens a projection or waits on its I/O.
     */
    public static final class Tracker implements Releasable {
        private final ShardMemory memory;
        private final List<AshQueryProjection> loaded = new ArrayList<>();

        /** All readers of a shard find the same counters through the segment's directory. */
        public Tracker(Directory directory) {
            memory = ShardCodecStateDirectory.getOrCreate(directory, ShardMemory.class, ShardMemory::new);
        }

        /** Records a projection when the reader starts retaining it, before publishing it to other searches. */
        public AshQueryProjection track(AshQueryProjection projection) {
            synchronized (memory) {
                loaded.add(projection);
                if (memory.references.merge(projection, 1, Integer::sum) == 1) {
                    projection.retainingShards.incrementAndGet();
                }
            }
            return projection;
        }

        @Override
        public void close() {
            synchronized (memory) {
                for (AshQueryProjection projection : loaded) {
                    if (memory.references.merge(projection, -1, Integer::sum) == 0) {
                        memory.references.remove(projection);
                        projection.retainingShards.decrementAndGet();
                    }
                }
                loaded.clear();
            }
        }
    }

    private static final class ShardMemory implements ShardCodecState {
        // A seeded projection can be the same object across segments. Separately decoded copies of a learned
        // projection cost memory each, even when their matrix ids match.
        private final IdentityHashMap<AshQueryProjection, Integer> references = new IdentityHashMap<>();

        @Override
        public synchronized long ramBytesUsed() {
            long bytes = 0;
            for (AshQueryProjection projection : references.keySet()) {
                // Holding this shard's lock keeps its reference live. Split the cost to avoid counting the
                // same bytes once per shard when index and node stats sum their shard contributions.
                bytes += projection.ramBytesUsed() / projection.retainingShards.get();
            }
            return bytes;
        }
    }

    /** Returns the identity of W's content, see {@link AshProjectionMatrix}. */
    public UUID id() {
        return id;
    }

    /** Returns the number of rows in W (original vector dimensionality). */
    public int originalDim() {
        return originalDim;
    }

    /** Returns the number of columns in W (projected dimensionality). */
    public int nDims() {
        return nDims;
    }

    /**
     * Projects {@code query} into the latent space, as {@code W^T @ query}, using int8 arithmetic.
     * The query is not centered, so the result can be used by both the float and the integer scorer.
     * Both scorers use the absolute values of the projection, so the query scale and the row scales
     * of W^T are applied to the integer result.
     *
     * @param query the raw query vector, length originalDim
     * @return the projected query, length nDims
     */
    public float[] projectQuery(float[] query) {
        if (query.length != originalDim) {
            throw new IllegalArgumentException("query.length " + query.length + " != originalDim " + originalDim);
        }
        byte[] queryQuantized = new byte[originalDim];
        float queryScale = AshUtils.quantizeInt8(query, 0, originalDim, queryQuantized, 0);

        int[] products = new int[nDims];
        ESVectorUtil.matrixVectorMultiply(values, nDims, originalDim, queryQuantized, products);

        float[] projected = new float[nDims];
        for (int j = 0; j < nDims; j++) {
            projected[j] = products[j] * queryScale * rowScales[j];
        }
        return projected;
    }
}
