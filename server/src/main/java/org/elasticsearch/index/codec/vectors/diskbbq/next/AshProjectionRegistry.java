/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The W the segments of one shard share, per field, and the seeds it starts from, see {@link AshProjectionMatrix}. State
 * of the shard's {@link ShardCodecStateDirectory}; a writer whose directory isn't wrapped gets a registry of its own.
 * Offering a seed costs every reader a read of its W's header when it opens, on every node.
 */
final class AshProjectionRegistry implements Accountable {

    private static final Logger logger = LogManager.getLogger(AshProjectionRegistry.class);

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AshProjectionRegistry.class) + RamUsageEstimator
        .shallowSizeOfInstance(ConcurrentHashMap.class);
    private static final long FIELD_RAM_BYTES_USED = RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + RamUsageEstimator
        .shallowSizeOfInstance(FieldState.class) + RamUsageEstimator.shallowSizeOfInstance(IdentityHashMap.class);
    /** The heap a seed holds: its entry, its candidate, and the candidate's header; not the reader, which its segment owns. */
    static final long SEED_RAM_BYTES_USED = RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + RamUsageEstimator.shallowSizeOfInstance(
        ESNextDiskASHVectorsWriter.InheritanceCandidate.class
    ) + RamUsageEstimator.shallowSizeOfInstance(AshProjectionMatrix.Header.class) + RamUsageEstimator.shallowSizeOfInstance(UUID.class);

    private final ConcurrentHashMap<String, FieldState> fields = new ConcurrentHashMap<>();

    private AshProjectionRegistry() {}

    /** Returns the registry of the shard that {@code directory}, a segment's {@code SegmentInfo.dir}, belongs to. */
    static AshProjectionRegistry of(Directory directory) {
        return ShardCodecStateDirectory.getOrCreate(directory, AshProjectionRegistry.class, AshProjectionRegistry::new);
    }

    /** The state of one field. All access is synchronized on the instance; reading matrices happens outside the lock. */
    private static final class FieldState {
        /** The field's shared W, or {@code null} if it has none. */
        private AshProjectionMatrix shared;
        /** The seeds offered for the field, by reader, until a writer takes them; then {@code null}, and offers are ignored. */
        private Map<ESNextDiskASHVectorsReader, ESNextDiskASHVectorsWriter.InheritanceCandidate> seeds = new IdentityHashMap<>();
    }

    private FieldState field(String field) {
        return fields.computeIfAbsent(field, f -> new FieldState());
    }

    /**
     * Offers a segment's W to seed its field's shared W, until the reader withdraws ({@link #withdrawSeeds}) or a writer
     * takes the seeds.
     */
    void offerSeed(ESNextDiskASHVectorsWriter.InheritanceCandidate seed) {
        FieldState state = field(seed.fieldInfo().name);
        synchronized (state) {
            if (state.seeds != null) {
                state.seeds.put(seed.reader(), seed);
            }
        }
    }

    /** Withdraws the seeds {@code reader} offered, as it is closed. */
    void withdrawSeeds(ESNextDiskASHVectorsReader reader) {
        for (FieldState state : fields.values()) {
            synchronized (state) {
                if (state.seeds != null) {
                    state.seeds.remove(reader);
                }
            }
        }
    }

    /**
     * Returns the field's shared W if it projects {@code originalDim} to {@code nDims}, or {@code null}. The first call for a
     * field without one takes its seeds and reads the one {@link ESNextDiskASHVectorsWriter#selectShareableCandidate}
     * selects, ties broken arbitrarily; if that read fails, as its reader closed meanwhile, there is none.
     */
    AshProjectionMatrix shared(String field, int originalDim, int nDims, int requiredSampleSize) {
        FieldState state = field(field);
        Map<ESNextDiskASHVectorsReader, ESNextDiskASHVectorsWriter.InheritanceCandidate> seeds;
        synchronized (state) {
            if (state.shared != null) {
                return hasShape(state.shared, originalDim, nDims) ? state.shared : null;
            }
            seeds = state.seeds;
            state.seeds = null;
        }
        if (seeds == null || seeds.isEmpty()) {
            return null;
        }
        AshProjectionMatrix seed = selectSeed(seeds, originalDim, nDims, requiredSampleSize);
        if (seed == null) {
            return null;
        }
        synchronized (state) {
            // another writer may have offered a W since the seeds were taken, and it is more recent
            if (state.shared == null) {
                state.shared = seed;
            }
            return hasShape(state.shared, originalDim, nDims) ? state.shared : null;
        }
    }

    private static AshProjectionMatrix selectSeed(
        Map<ESNextDiskASHVectorsReader, ESNextDiskASHVectorsWriter.InheritanceCandidate> seeds,
        int originalDim,
        int nDims,
        int requiredSampleSize
    ) {
        List<ESNextDiskASHVectorsWriter.InheritanceCandidate> candidates = new ArrayList<>();
        for (ESNextDiskASHVectorsWriter.InheritanceCandidate seed : seeds.values()) {
            if (ESNextDiskASHVectorsWriter.inheritable(seed.header(), originalDim, nDims)) {
                candidates.add(seed);
            }
        }
        var selected = ESNextDiskASHVectorsWriter.selectShareableCandidate(requiredSampleSize, candidates);
        if (selected == null) {
            return null;
        }
        try {
            return selected.read();
        } catch (AlreadyClosedException | IOException e) {
            logger.debug(() -> "could not read the ASH projection seed of field [" + selected.fieldInfo().name + "]", e);
            return null;
        } catch (RuntimeException e) {
            // how reading a closed input fails depends on the directory: Lucene's MockDirectoryWrapper throws a plain
            // RuntimeException, for instance; as seeding is a hint, it doesn't fail the writer, but a bug must be seen
            logger.warn(() -> "could not read the ASH projection seed of field [" + selected.fieldInfo().name + "]", e);
            return null;
        }
    }

    /**
     * Offers the W a segment of the field was just written with: it becomes the field's shared W if learned from at least
     * {@code requiredSampleSize} vectors and the field has none of its shape.
     */
    void offer(String field, AshProjectionMatrix matrix, int requiredSampleSize) {
        FieldState state = field(field);
        synchronized (state) {
            state.seeds = null;
            if (shareable(matrix, requiredSampleSize)
                && (state.shared == null || hasShape(state.shared, matrix.originalDim(), matrix.nDims()) == false)) {
                state.shared = matrix;
            }
        }
    }

    /**
     * Records that a flush or merge rejected {@code stale} for {@code replacement}: if {@code stale} is the field's shared W,
     * {@code replacement} replaces it if learned from at least {@code requiredSampleSize} vectors; if the shared W is another
     * one, or there is none, {@code replacement} is offered instead ({@link #offer}).
     */
    void replace(String field, AshProjectionMatrix stale, AshProjectionMatrix replacement, int requiredSampleSize) {
        FieldState state = field(field);
        synchronized (state) {
            if (state.shared != null && state.shared.id().equals(stale.id())) {
                state.seeds = null;
                if (shareable(replacement, requiredSampleSize)) {
                    state.shared = replacement;
                }
                return;
            }
        }
        offer(field, replacement, requiredSampleSize);
    }

    private static boolean shareable(AshProjectionMatrix matrix, int requiredSampleSize) {
        return matrix.kind() == AshProjectionMatrix.Kind.LEARNED && matrix.trainingSampleSize() >= requiredSampleSize;
    }

    private static boolean hasShape(AshProjectionMatrix matrix, int originalDim, int nDims) {
        return matrix.originalDim() == originalDim && matrix.nDims() == nDims;
    }

    /** Counts the shared W and the seeds, but not the readers that offered them, which their segments own. */
    @Override
    public long ramBytesUsed() {
        long ramBytesUsed = BASE_RAM_BYTES_USED;
        for (FieldState state : fields.values()) {
            synchronized (state) {
                ramBytesUsed += FIELD_RAM_BYTES_USED;
                if (state.shared != null) {
                    ramBytesUsed += state.shared.ramBytesUsed();
                }
                if (state.seeds != null) {
                    ramBytesUsed += state.seeds.size() * SEED_RAM_BYTES_USED;
                }
            }
        }
        return ramBytesUsed;
    }
}
