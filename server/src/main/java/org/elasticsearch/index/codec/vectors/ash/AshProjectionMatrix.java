/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.UUID;

/**
 * Serialization for the ASH projection matrix W in transposed form.
 * Stored in the preconditioner slot of the {@code .cenivf} file.
 * <p>
 * Centroids are not stored here — in the IVF context, each posting list implicitly
 * defines its own centroid, so no separate centroid storage is needed.
 * <p>
 * Format:
 * <pre>
 *   [int] originalDim (number of rows in W)
 *   [int] nDims (number of columns in W, i.e. projected dimensions)
 *   [byte] kind: 1 if learned, 2 if seeded, see {@link Kind}
 *   [long, long] id
 *   [int] trainingSampleSize
 *   [float] retainedEnergy
 *   if learned:
 *     [float[originalDim * nDims]] WT matrix in row-major order (little-endian)
 *   if seeded:
 *     [long] seed
 * </pre>
 * <p>
 * The id identifies the content of W: a newly trained matrix gets a new random (version 4) UUID, and a matrix that is reused as-is,
 * for instance by a merge from one of its input segments, keeps its id. Two segments with the same id therefore have the
 * same W, so a query projected through one of them can be reused for the other, and readers can share a single in-memory
 * copy. The training sample size is the number of vectors W's subspace was estimated from, 0 if none, so that a matrix
 * can be reused only by segments for which it is as good as one they would learn themselves. The retained energy is the
 * fraction of its training sample's energy that W's subspace retains, 0 if none, against which a segment that reuses W
 * checks how well W fits its own vectors.
 * <p>
 * A seeded matrix is a random orthonormal projection generated from a seed rather than learned from data, see
 * {@link SeededProjections}. Only its seed is stored, its id is derived from its shape and seed, and its W^T is shared by
 * every segment that uses it. Nothing is learned into it, so it is never inherited at merge.
 *
 * <h2>Reuse at merge</h2>
 * With dimensionality reduction, a merge keeps the W of one of its inputs as-is, with its id, if W was learned from a full
 * sample ({@code trainingFactor x dims} vectors) and fits the merged vectors: the subspace it spans must retain at least
 * {@code 1 - tolerance} of the energy of the merged training sample, centered by cluster, that a short refinement of it
 * retains (the two multiplications a warm start runs). A rotation within the subspace doesn't change the energy, and the
 * comparison is relative to the merged vectors, so it doesn't depend on their scale or spectrum. Of several such inputs, the
 * W used by the most live vectors is checked. A W that doesn't fit, as after the distribution of the indexed data shifts,
 * is not refined, since a short refinement stays anchored to it: the merge learns a new W from its sample, as training from
 * scratch does (#160522). The subspace refined from W can stay where W is, though, when the new data's directions are
 * orthogonal to W's subspace, as W's subspace is then nearly invariant under the merged second-moment matrix. So W must also
 * retain at least {@code 1 - retainedEnergyTolerance} of its recorded retained energy (see {@link #retainedEnergy}) on the
 * merged sample, which such a shift brings down.
 * <p>
 * A merge of fewer vectors than a full sample, as merges of a shard's small segments are, is only checked against the
 * recorded retained energy. The refined subspace is fitted to the vectors it is compared on, so on a small sample it
 * retains more of them than any W learned from other vectors of the same distribution: 2.2-2.5% more on merges of 2,000 to
 * 11,000 dbpedia vectors (3072 dims), which rejected a W that retained 99.6-99.8% of its recorded energy on them. Each such
 * merge then learned a W of its own, and a shard's segments ended with as many distinct W as these merges.
 * <p>
 * Otherwise a merge warm-starts from the learned input W with the most live vectors, or trains. Without dimensionality
 * reduction it always does: every rotation of the whole space retains all the energy, so the check cannot judge it.
 * <p>
 * The tolerance, 2%, is experimental: on Cohere, GIST and dbpedia, merges of vectors from one distribution retained
 * 0.989-0.997 of the refined energy, and merges across a shift between embedding models 0.867-0.930. As the comparison is
 * with a short refinement rather than the best subspace, a strong shift is caught and a mild one may not be.
 *
 * <h2>Sharing across a shard's segments</h2>
 * The segments of a shard share one W per field, so that a search projects its query once (see
 * {@code QueryTransformCache}) and flushes skip learning W. The shard's shared W is per-shard state that writers keep in
 * {@code AshProjectionRegistry}; only a W learned from a full sample, with dimensionality reduction, is shared.
 * <ul>
 *     <li>A flush uses the shared W if, on a sample of its vectors, W retains at least {@code 1 - retainedEnergyTolerance}
 *     (5%, experimental) of its recorded retained energy: 0.986-0.996 on Cohere, GIST and dbpedia, 0.51 after a shift between
 *     embedding models. This costs well under 1% of learning W, as no second-moment matrix is built. A flush too small to
 *     learn W from uses the seeded projection, to store only the seed.</li>
 *     <li>A merge tries the shared W first, with the checks above.</li>
 *     <li>A flush or merge that rejects the shared W learns its own, which replaces it if learned from a full sample. A
 *     partial-sample W leaves it, as the segments it still fits keep using it and those it doesn't reject it too.</li>
 *     <li>The registry starts empty with every {@code Store}, as after a restart or relocation. The first full-sample W a
 *     flush or merge writes, or flushes learn together (below), becomes shared: a merge reuses the W most of its inputs'
 *     vectors use, if it fits, and a flush learns one, onto which later merges move the older segments.</li>
 *     <li>Until a W is shared, each flush too small to learn W from a full sample itself adds the second-moment matrix of
 *     its vectors, centered by cluster and normalized, to a running sum per field in the registry, see
 *     {@link SecondMomentAccumulator}. Once the sum covers a full sample, W is learned from it, once, and becomes the
 *     shared W, even if the flush that completed the sum is too small to use it; until then, flushes learn their own. W
 *     learned from the sum is the one learned from all its vectors together, as the second-moment matrix is a sum over
 *     vectors. It is rotated randomly: Procrustes iterations would need the vectors themselves, so flushes don't add to a
 *     sum when they are configured, nor without dimensionality reduction, where W is the seeded rotation. Refresh-driven
 *     flushes have a few hundred vectors per indexing thread, so none learns W from a full sample: without the sum, the
 *     first shared W would come from a merge, and every merge started before it would learn a W of its own, each of which
 *     a search projects its query with. The sum is one {@code dims x dims} float matrix per field per shard, from the first
 *     flush that adds to it until a W is shared: 37.7 MB at 3072 dimensions, 2.4 MB at 768.</li>
 * </ul>
 */
public final class AshProjectionMatrix implements Accountable {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AshProjectionMatrix.class) + RamUsageEstimator
        .shallowSizeOfInstance(UUID.class);

    /** How W was made, which decides what is stored of it and whether a merge may inherit it. */
    public enum Kind {
        /** Learned from data, via PCA and a rotation, and stored as its W^T. A merge may inherit or warm-start from it. */
        LEARNED((byte) 1),
        /** A random orthonormal projection generated from a seed, which is all that is stored. A merge never inherits it. */
        SEEDED((byte) 2);

        private final byte id;

        Kind(byte id) {
            this.id = id;
        }

        private static Kind fromId(byte id) {
            for (Kind kind : values()) {
                if (kind.id == id) {
                    return kind;
                }
            }
            throw new IllegalArgumentException("unknown ASH projection matrix kind [" + id + "]");
        }
    }

    private final float[] wT;
    private final int originalDim;
    private final int nDims;
    private final Kind kind;
    private final UUID id;
    private final int trainingSampleSize;
    private final float retainedEnergy;
    // only meaningful if the kind is SEEDED
    private final long seed;

    private AshProjectionMatrix(
        float[] wT,
        int originalDim,
        int nDims,
        Kind kind,
        UUID id,
        int trainingSampleSize,
        float retainedEnergy,
        long seed
    ) {
        if (wT.length != originalDim * nDims) {
            throw new IllegalArgumentException("wT.length " + wT.length + " != originalDim * nDims " + (originalDim * nDims));
        }
        if (trainingSampleSize < 0) {
            throw new IllegalArgumentException("trainingSampleSize must not be negative, got " + trainingSampleSize);
        }
        if (Float.isFinite(retainedEnergy) == false || retainedEnergy < 0) {
            throw new IllegalArgumentException("retainedEnergy must be finite and not negative, got " + retainedEnergy);
        }
        this.wT = wT;
        this.originalDim = originalDim;
        this.nDims = nDims;
        this.kind = Objects.requireNonNull(kind);
        this.id = Objects.requireNonNull(id);
        this.trainingSampleSize = trainingSampleSize;
        this.retainedEnergy = retainedEnergy;
        this.seed = seed;
    }

    /**
     * Returns a {@link Kind#LEARNED} projection matrix, stored as its W^T.
     *
     * @param wT          the transposed projection matrix in row-major order, length originalDim*nDims
     * @param originalDim number of rows (original vector dimensionality)
     * @param nDims       number of columns (projected dimensionality)
     * @param id          the identity of W's content, see {@link AshProjectionMatrix}
     * @param trainingSampleSize the number of vectors W's subspace was estimated from, 0 if none
     * @param retainedEnergy the fraction of the training sample's energy that W's subspace retains, 0 if none
     */
    public static AshProjectionMatrix of(float[] wT, int originalDim, int nDims, UUID id, int trainingSampleSize, float retainedEnergy) {
        return new AshProjectionMatrix(wT, originalDim, nDims, Kind.LEARNED, id, trainingSampleSize, retainedEnergy, 0L);
    }

    /**
     * Returns the random orthonormal projection of the given shape generated from {@code seed}, generating it with
     * {@code executor}, or on the calling thread if {@code null}, if it is not cached; the result does not depend on the
     * executor.
     */
    public static AshProjectionMatrix seeded(int originalDim, int nDims, long seed, TaskExecutor executor) {
        return new AshProjectionMatrix(
            SeededProjections.wT(originalDim, nDims, seed, executor),
            originalDim,
            nDims,
            Kind.SEEDED,
            SeededProjections.id(originalDim, nDims, seed),
            0,
            0f,
            seed
        );
    }

    /** Returns how W was made, see {@link Kind}. */
    public Kind kind() {
        return kind;
    }

    /**
     * Throws an {@link IllegalArgumentException} unless this matrix projects {@code expectedOriginalDim} dimensions to
     * {@code expectedNDims}. Callers only pass along matrices of the shape they expect, so a mismatch is a bug.
     */
    public void requireShape(int expectedOriginalDim, int expectedNDims) {
        if (originalDim != expectedOriginalDim || nDims != expectedNDims) {
            throw new IllegalArgumentException(
                "projection matrix projects ["
                    + originalDim
                    + "] to ["
                    + nDims
                    + "] dims but expected ["
                    + expectedOriginalDim
                    + "] to ["
                    + expectedNDims
                    + "]"
            );
        }
    }

    /** Counts W^T, which a seeded matrix shares with the other matrices of its shape and seed. */
    @Override
    public long ramBytesUsed() {
        return BASE_RAM_BYTES_USED + RamUsageEstimator.sizeOf(wT);
    }

    /** Returns the identity of W's content. */
    public UUID id() {
        return id;
    }

    /** Returns the number of vectors W's subspace was estimated from, 0 if none. */
    public int trainingSampleSize() {
        return trainingSampleSize;
    }

    /**
     * Returns the fraction of its training sample's energy that W's subspace retains, 0 if none: the mean, over the sample's
     * vectors, centered by cluster and normalized, of the fraction of each that W keeps. A segment checks how well a W it
     * reuses fits its own vectors against it.
     */
    public float retainedEnergy() {
        return retainedEnergy;
    }

    /**
     * Returns the transposed projection matrix W^T in row-major order, shape (nDims, originalDim). It may be shared with
     * other matrices, so it must not be modified.
     *
     * @return the transposed projection matrix
     */
    public float[] wT() {
        return wT;
    }

    /**
     * Returns the number of rows in W (original vector dimensionality).
     */
    public int originalDim() {
        return originalDim;
    }

    /**
     * Returns the number of columns in W (projected dimensionality).
     */
    public int nDims() {
        return nDims;
    }

    /**
     * Writes the projection matrix to the given output.
     *
     * @param out the index output to write to
     * @throws IOException if an I/O error occurs
     */
    public void write(IndexOutput out) throws IOException {
        out.writeInt(originalDim);
        out.writeInt(nDims);
        out.writeByte(kind.id);
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
        out.writeInt(trainingSampleSize);
        out.writeInt(Float.floatToIntBits(retainedEnergy));
        switch (kind) {
            case LEARNED -> {
                ByteBuffer buffer = ByteBuffer.allocate(wT.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
                buffer.asFloatBuffer().put(wT);
                out.writeBytes(buffer.array(), buffer.capacity());
            }
            case SEEDED -> out.writeLong(seed);
        }
    }

    /**
     * Reads a projection matrix from the given input, with its float W^T, as writers and merges need.
     *
     * @param in the index input to read from
     * @return the deserialized projection matrix
     * @throws IOException if an I/O error occurs
     */
    public static AshProjectionMatrix read(IndexInput in) throws IOException {
        Header header = readHeader(in);
        return switch (header.kind()) {
            case LEARNED -> {
                float[] wT = new float[header.originalDim() * header.nDims()];
                in.readFloats(wT, 0, wT.length);
                yield of(wT, header.originalDim(), header.nDims(), header.id(), header.trainingSampleSize(), header.retainedEnergy());
            }
            case SEEDED -> seeded(header.originalDim(), header.nDims(), readSeed(in, header), null);
        };
    }

    /**
     * Reads the int8 projection of queries through a projection matrix from the given input, as searches need, without
     * holding the float W^T in memory.
     *
     * @param in the index input to read from
     * @return the query projection
     * @throws IOException if an I/O error occurs
     */
    public static AshQueryProjection readQueryProjection(IndexInput in) throws IOException {
        Header header = readHeader(in);
        int originalDim = header.originalDim();
        return switch (header.kind()) {
            case LEARNED -> AshQueryProjection.quantize(
                header.id(),
                originalDim,
                header.nDims(),
                (j, row) -> in.readFloats(row, 0, originalDim)
            );
            case SEEDED -> SeededProjections.queryProjection(originalDim, header.nDims(), readSeed(in, header));
        };
    }

    /**
     * What is stored of a projection matrix before its W^T or seed: enough to decide whether to read the matrix, for
     * instance to choose which input segment's matrix a merge inherits.
     */
    public record Header(int originalDim, int nDims, Kind kind, UUID id, int trainingSampleSize, float retainedEnergy) {
        /** Returns whether the matrix projects vectors of {@code expectedOriginalDim} dimensions to {@code expectedNDims}. */
        public boolean hasShape(int expectedOriginalDim, int expectedNDims) {
            return originalDim == expectedOriginalDim && nDims == expectedNDims;
        }

        /** Returns whether W was learned, rather than seeded, from at least {@code sampleSize} vectors. */
        public boolean learnedFromAtLeast(int sampleSize) {
            return kind == Kind.LEARNED && trainingSampleSize >= sampleSize;
        }
    }

    /** Reads the {@link Header} of a projection matrix, leaving the input before its W^T or seed. */
    public static Header readHeader(IndexInput in) throws IOException {
        int originalDim = in.readInt();
        int nDims = in.readInt();
        Kind kind;
        try {
            kind = Kind.fromId(in.readByte());
        } catch (IllegalArgumentException e) {
            throw new CorruptIndexException(e.getMessage(), in, e);
        }
        UUID id = new UUID(in.readLong(), in.readLong());
        int trainingSampleSize = in.readInt();
        if (trainingSampleSize < 0) {
            throw new CorruptIndexException("ASH projection matrix training sample size [" + trainingSampleSize + "] is negative", in);
        }
        float retainedEnergy = Float.intBitsToFloat(in.readInt());
        if (Float.isFinite(retainedEnergy) == false || retainedEnergy < 0) {
            throw new CorruptIndexException("ASH projection matrix retained energy [" + retainedEnergy + "] is invalid", in);
        }
        return new Header(originalDim, nDims, kind, id, trainingSampleSize, retainedEnergy);
    }

    private static long readSeed(IndexInput in, Header header) throws IOException {
        long seed = in.readLong();
        // the id is derived from the shape and seed, so a mismatch means the derivation, and maybe the projection, changed
        if (SeededProjections.id(header.originalDim(), header.nDims(), seed).equals(header.id()) == false) {
            throw new CorruptIndexException("ASH seeded projection id [" + header.id() + "] does not match its shape and seed", in);
        }
        return seed;
    }

    /**
     * Returns the byte size of the serialized data.
     *
     * @return total bytes when serialized
     */
    public long byteSize() {
        long header = Integer.BYTES * 2L + Byte.BYTES + Long.BYTES * 2L + Integer.BYTES + Float.BYTES;
        return header + switch (kind) {
            case LEARNED -> (long) originalDim * nDims * Float.BYTES;
            case SEEDED -> Long.BYTES;
        };
    }
}
