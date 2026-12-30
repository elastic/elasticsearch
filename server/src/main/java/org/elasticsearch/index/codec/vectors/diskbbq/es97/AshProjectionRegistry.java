/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.es97;

import org.apache.lucene.store.Directory;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.store.ShardCodecState;
import org.elasticsearch.index.store.ShardCodecStateDirectory;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The W the segments of one shard share, per field, see {@link AshProjectionMatrix}. State of the shard's
 * {@link ShardCodecStateDirectory}; a writer whose directory isn't wrapped gets a registry of its own.
 */
final class AshProjectionRegistry implements ShardCodecState {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AshProjectionRegistry.class) + RamUsageEstimator
        .shallowSizeOfInstance(ConcurrentHashMap.class);

    private final ConcurrentHashMap<String, AshProjectionMatrix> shared = new ConcurrentHashMap<>();

    private AshProjectionRegistry() {}

    /** Returns the registry of the shard that {@code directory}, a segment's {@code SegmentInfo.dir}, belongs to. */
    static AshProjectionRegistry of(Directory directory) {
        return ShardCodecStateDirectory.getOrCreate(directory, AshProjectionRegistry.class, AshProjectionRegistry::new);
    }

    /** Returns the field's shared W, if it has one that projects {@code originalDim} to {@code nDims}. */
    Optional<AshProjectionMatrix> shared(String field, int originalDim, int nDims) {
        return Optional.ofNullable(shared.get(field)).filter(matrix -> hasShape(matrix, originalDim, nDims));
    }

    /**
     * Offers the W a segment of the field was just written with: it becomes the field's shared W if learned from at least
     * {@code requiredSampleSize} vectors and the field has none of its shape.
     */
    void offer(String field, AshProjectionMatrix matrix, int requiredSampleSize) {
        if (shareable(matrix, requiredSampleSize)) {
            shared.compute(field, (f, current) -> current == null || sameShape(current, matrix) == false ? matrix : current);
        }
    }

    /**
     * Records that a flush or merge rejected {@code stale} for {@code replacement}: if {@code stale} is the field's shared W,
     * {@code replacement} replaces it if learned from at least {@code requiredSampleSize} vectors; if the shared W is another
     * one, or there is none, {@code replacement} is offered instead ({@link #offer}).
     */
    void replace(String field, AshProjectionMatrix stale, AshProjectionMatrix replacement, int requiredSampleSize) {
        if (shareable(replacement, requiredSampleSize)) {
            shared.compute(
                field,
                (f, current) -> current == null || current.id().equals(stale.id()) || sameShape(current, replacement) == false
                    ? replacement
                    : current
            );
        }
    }

    private static boolean shareable(AshProjectionMatrix matrix, int requiredSampleSize) {
        return matrix.kind() == AshProjectionMatrix.Kind.LEARNED && matrix.trainingSampleSize() >= requiredSampleSize;
    }

    private static boolean sameShape(AshProjectionMatrix a, AshProjectionMatrix b) {
        return hasShape(a, b.originalDim(), b.nDims());
    }

    private static boolean hasShape(AshProjectionMatrix matrix, int originalDim, int nDims) {
        return matrix.originalDim() == originalDim && matrix.nDims() == nDims;
    }

    @Override
    public long ramBytesUsed() {
        long ramBytesUsed = BASE_RAM_BYTES_USED;
        for (AshProjectionMatrix matrix : shared.values()) {
            ramBytesUsed += RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + matrix.ramBytesUsed();
        }
        return ramBytesUsed;
    }
}
