/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.search.TaskExecutor;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.simdvec.AshSphericalScalarQuantizer;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.simdvec.ESVectorizationProvider;
import org.elasticsearch.simdvec.VectorScorerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;
import java.util.function.IntUnaryOperator;

/**
 * Asymmetric Hashing quantizer. Learns a projection matrix W that maps vectors from
 * original space to a low-dimensional latent space optimized for quantization fidelity.
 * <p>
 * The algorithm:
 * <ol>
 *   <li>KMeans clustering partitions vectors (handled externally via HierarchicalKMeans)</li>
 *   <li>Vectors are centered by subtracting their cluster centroid and normalized</li>
 *   <li>A projection matrix W = P R is built: P spans the dominant subspace of the (centered, normalized)
 *       training vectors, found by subspace iteration on their second-moment matrix, and R is an orthogonal
 *       rotation that spreads variance across the projected coordinates. R is random, which does so on average,
 *       unless Procrustes iterations are configured to refine it for inner product preservation after quantization</li>
 *   <li>Vectors are projected via W, then quantized (binary or multi-bit spherical)</li>
 *   <li>Per-vector scale and offset are stored for dot product reconstruction</li>
 * </ol>
 * <p>
 * The code carries the direction of a vector and the scale its magnitude, so ASH is a gain-shape quantizer. The scale is
 * {@code γ ‖x - μ‖ / ‖code‖}, with the gain {@code γ = C / (λ + (1 - λ) C²)}, where {@code C} is the cosine between the
 * projected vector and its code. The weight {@code λ} runs from the unbiased gain ({@code λ = 0}, {@code γ = 1 / C}) to
 * the projection gain ({@code λ = 1}, {@code γ = C}), and includes the stored norm ({@code γ = 1}) at the per-vector weight
 * {@code λ = C / (1 + C)}. The code maximizes {@code C} whatever {@code λ} is, so only the scale depends on it; see
 * {@link #GAIN_WEIGHT} for the value used.
 * <p>
 * At query time, the query is projected via W but NOT quantized (asymmetric scoring),
 * yielding higher recall than symmetric approaches.
 * <p>
 * All matrices (W, Wt, P, R, etc.) are represented as flat row-major {@code float[]} of
 * length rows*cols.
 */
public final class AsymmetricHashingQuantizer {

    private static final Logger logger = LogManager.getLogger(AsymmetricHashingQuantizer.class);

    private static final VectorScorerFactory FACTORY = ESVectorizationProvider.getInstance().getVectorScorerFactory();

    /** Training method for the projection matrix W. */
    public enum Method {
        /** Learn the subspace of W by PCA of the training vectors, then rotate it (randomly, or refined by Procrustes iterations). */
        LEARNED,
        /** Use a random orthogonal matrix (no training). */
        RANDOM
    }

    private final float projectedDimsFraction;
    private final int maxProjectedDims;
    private final Method method;
    private final int bitsPerDim;
    private final int nTrainingIterations;
    private final int trainingFactor;
    private final long seed;
    private final AshSphericalScalarQuantizer quantizer;
    private final TaskExecutor executor;
    // Training reserves its working memory here before allocating it, and throws CircuitBreakingException if it can't.
    private final CircuitBreaker breaker;

    /**
     * Rows of the training sample gathered before they are folded into the second-moment matrix. The
     * sample itself is never held in memory, so the training footprint is O(originalDim^2) however
     * large the sample is; this only needs to be big enough for the block multiply to be efficient.
     */
    private static final int SECOND_MOMENT_BLOCK_ROWS = 1024;

    /**
     * Cap on the number of vectors in the projected training sample used by the Procrustes iterations (only when
     * {@code nTrainingIterations} is positive). Unlike the second-moment matrix, that sample is held in memory, and the
     * iterations cost O(vectors * nDims^2) each, so it is bounded however large the training sample for the subspace is.
     */
    static final int MAX_PROCRUSTES_SAMPLES = 8192;

    /**
     * Largest bit width for which blocks are projected with int8 arithmetic. At 8 bits the int8 rounding
     * error is as large as the quantization step, and doubles the dot product reconstruction error.
     */
    static final int MAX_INT8_PROJECTION_BITS = 4;

    /**
     * The weight {@code λ} of the gain, chosen from recall sweeps over embedding datasets at 1, 2 and 4 bits with quantized
     * queries; see https://github.com/elastic/elasticsearch/pull/169497.
     */
    static final double GAIN_WEIGHT = 0.2;

    /** The gain for the cosine {@code C} between a projected vector and its code, at weight {@code λ}; see the class Javadoc. */
    static double gain(double cosine, double weight) {
        return cosine / Math.fma(1 - weight, cosine * cosine, weight);
    }

    /**
     * A {@link Method#LEARNED} quantizer configured by {@code ashConfig}, with a fixed seed. Flushes train with the config's
     * flush training factor and merges with its training factor, so the caller chooses {@code trainingFactor}.
     */
    public static AsymmetricHashingQuantizer of(
        IvfSegmentConfig.AshConfig ashConfig,
        int trainingFactor,
        TaskExecutor executor,
        CircuitBreaker breaker
    ) {
        return new AsymmetricHashingQuantizer(
            ashConfig.projectedDimsFraction(),
            ashConfig.maxProjectedDims(),
            ashConfig.bitsPerDim(),
            Method.LEARNED,
            ashConfig.trainingIterations(),
            trainingFactor,
            42L,
            executor,
            breaker
        );
    }

    /**
     * Creates an ASH quantizer with the given configuration.
     *
     * @param projectedDimsFraction fraction of original dimensions to project to (e.g. 0.5 for half)
     * @param maxProjectedDims
     *        maximum number of projected dims
     *        (calculated as {@code min(maxProjectedDims, originalDim * projectedDimsFraction)}
     * @param bitsPerDim bits per projected dimension in the body
     * @param method training method for W
     * @param nTrainingIterations number of Procrustes iterations refining the rotation of the PCA subspace (for LEARNED);
     *        zero keeps the rotation random
     * @param trainingFactor multiplier on dimension for training sample size
     * @param seed random seed
     * @throws IllegalArgumentException if any argument is outside its valid range
     */
    public AsymmetricHashingQuantizer(
        float projectedDimsFraction,
        int maxProjectedDims,
        int bitsPerDim,
        Method method,
        int nTrainingIterations,
        int trainingFactor,
        long seed,
        TaskExecutor executor
    ) {
        this(
            projectedDimsFraction,
            maxProjectedDims,
            bitsPerDim,
            method,
            nTrainingIterations,
            trainingFactor,
            seed,
            executor,
            NoopCircuitBreaker.INSTANCE
        );
    }

    /**
     * As {@link #AsymmetricHashingQuantizer(float, int, int, Method, int, int, long, TaskExecutor)}, with the circuit breaker
     * that the training methods reserve their working memory on. They throw
     * {@link org.elasticsearch.common.breaker.CircuitBreakingException} before they allocate it if the breaker refuses, and
     * callers fall back to a projection that needs no training, see {@link #seededProjection}.
     */
    public AsymmetricHashingQuantizer(
        float projectedDimsFraction,
        int maxProjectedDims,
        int bitsPerDim,
        Method method,
        int nTrainingIterations,
        int trainingFactor,
        long seed,
        TaskExecutor executor,
        CircuitBreaker breaker
    ) {
        if (projectedDimsFraction <= 0 || projectedDimsFraction > 1.0f) {
            throw new IllegalArgumentException("projectedDimsFraction must be in (0, 1]");
        }
        if (maxProjectedDims <= 0) {
            throw new IllegalArgumentException("maxProjectedDims must be > 0");
        }
        IvfSegmentConfig.AshConfig.validateBitsPerDim(bitsPerDim);
        if (nTrainingIterations < 0) {
            throw new IllegalArgumentException("nTrainingIterations must not be negative");
        }
        this.projectedDimsFraction = projectedDimsFraction;
        this.maxProjectedDims = maxProjectedDims;
        this.method = method;
        this.bitsPerDim = bitsPerDim;
        this.nTrainingIterations = nTrainingIterations;
        this.trainingFactor = trainingFactor;
        this.seed = seed;
        this.quantizer = FACTORY.newAshSphericalScalarQuantizer(bitsPerDim);
        this.executor = executor;
        this.breaker = Objects.requireNonNull(breaker);
    }

    /**
     * Computes the number of projected dimensions for a given original dimension.
     *
     * @param originalDim the original vector dimensionality
     * @return the number of projected dimensions
     */
    public int nDims(int originalDim) {
        return Math.min(maxProjectedDims, (int) (originalDim * projectedDimsFraction));
    }

    /**
     * Result of training a projection matrix: the matrix as stored with the segment, which carries W^T, whether W was
     * learned, its id, and the number of vectors its subspace was estimated from, together with W itself, which encoding
     * needs. The quantizer is the sole owner of these, so callers must not re-derive them:
     * <ul>
     *     <li>{@code learned} means W may be inherited or warm-started at merge. The seeded projection is not.</li>
     *     <li>A new W gets a new id; an existing matrix returned unchanged, by {@link #trainWarmStart} or for a merge that
     *     reuses it as-is ({@link #unchangedProjection}), keeps its own.</li>
     *     <li>The training sample size is the number of vectors W's subspace was estimated from, 0 if none (the seeded
     *     projection); for an existing matrix returned unchanged, its own.</li>
     * </ul>
     *
     * @param w      the projection matrix W in row-major order, shape (originalDim, nDims)
     * @param matrix the projection matrix as stored with the segment, with W^T, shape (nDims, originalDim)
     */
    record TrainedProjection(float[] w, AshProjectionMatrix matrix) {

        /** The transposed projection matrix W^T in row-major order, shape (nDims, originalDim). */
        float[] wT() {
            return matrix.wT();
        }

        /** Whether W may be inherited or warm-started at merge. */
        boolean learned() {
            return matrix.kind() == AshProjectionMatrix.Kind.LEARNED;
        }
    }

    /** A newly learned projection, with a new id. */
    private static TrainedProjection newProjection(float[] wT, int originalDim, int nDims, int trainingSampleSize, float retainedEnergy) {
        return withW(AshProjectionMatrix.of(wT, originalDim, nDims, UUID.randomUUID(), trainingSampleSize, retainedEnergy));
    }

    /**
     * The fraction of the energy of the second-moment matrix {@code secondMoment} that the subspace spanned by the
     * orthonormal rows of {@code basisT} retains, see {@link AshProjectionMatrix#retainedEnergy}; 0 if it has none.
     */
    private float retainedFraction(float[] secondMoment, float[] basisT, int originalDim, int nDims) {
        double trace = AshUtils.trace(secondMoment, originalDim);
        return trace <= 0 ? 0f : (float) (AshUtils.retainedEnergy(secondMoment, basisT, originalDim, nDims, executor) / trace);
    }

    /**
     * The random orthonormal projection generated from this quantizer's seed, which segments store as the seed alone and
     * share, see {@link AshProjectionMatrix#seeded}. Nothing is learned into it, so it is never inherited at merge.
     */
    TrainedProjection seededProjection(int originalDim, int nDims) {
        return withW(AshProjectionMatrix.seeded(originalDim, nDims, seed, executor));
    }

    private static TrainedProjection withW(AshProjectionMatrix matrix) {
        return new TrainedProjection(ESVectorUtil.transposeMatrix(matrix.wT(), matrix.nDims(), matrix.originalDim()), matrix);
    }

    /** An existing projection, unchanged, keeping its id and training sample size. */
    static TrainedProjection unchangedProjection(AshProjectionMatrix matrix) {
        return withW(matrix);
    }

    /**
     * Reserves {@code bytes} on the breaker, throwing {@link org.elasticsearch.common.breaker.CircuitBreakingException} if it
     * refuses. The caller allocates only after this returns, and releases the reservation when it no longer holds the memory.
     */
    private Releasable reserve(long bytes, String label) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, label);
        return Releasables.assertOnce(() -> breaker.addWithoutBreaking(-bytes));
    }

    /**
     * An upper bound of the bytes that learning W from the second-moment matrix of a training sample holds at once:
     * the sample's indices, the second-moment matrix and its block product, the sample blocks, the subspace iteration and its
     * orthonormalization, the rotation and, with Procrustes iterations, the projected training sample. The projection that is
     * returned is not included: it is needed whether W is learned or not.
     */
    static long trainingBytes(int count, int originalDim, int nDims, int trainingSize, int nTrainingIterations) {
        long d = originalDim;
        long k = nDims;
        long block = Math.min(trainingSize, SECOND_MOMENT_BLOCK_ROWS);
        // secondMoment + blockProduct + block + blockT + dominantSubspace + randomOrthogonal + another spare d*k
        // this over-estimates a bit, as these blocks are not all allocated all at once
        // there are also several smaller allocations not included here, so we make sure those are covered by default
        long floats = 2 * d * d + 2 * block * d + 4 * d * k + k * k + d * k;
        long procrustesSize = Math.min(trainingSize, MAX_PROCRUSTES_SAMPLES);
        if (nTrainingIterations > 0 && procrustesSize >= nDims) {
            // xTraining + xLD + xLdT + xTransformed + centeredCodes + codeNorms + p + w + m + r + 4x procrustes arrays
            floats += procrustesSize * d + 4 * procrustesSize * k + procrustesSize + 2 * d * k + 2 * k * k + 4 * k * k;
        }
        // sampleIndices holds all the indices and the sample's copy of them at once
        long ints = (long) count + trainingSize;
        return (floats + ints) * Float.BYTES;
    }

    /**
     * An upper bound of the bytes that {@link #learnedFromSecondMoment} holds at once, beyond the second-moment matrix it is
     * given: the subspace iteration and its orthonormalization, and the rotation, as counted in {@link #trainingBytes}.
     */
    static long secondMomentLearningBytes(int originalDim, int nDims) {
        long d = originalDim;
        long k = nDims;
        return (4 * d * k + k * k + d * k) * Float.BYTES;
    }

    /** An upper bound of the bytes that {@link #sampledRetainedEnergy} holds at once. */
    static long sampledEnergyBytes(int count, int originalDim, int nDims) {
        long sample = Math.min(count, FIT_CHECK_SAMPLE_SIZE);
        long block = Math.min(sample, SECOND_MOMENT_BLOCK_ROWS);
        // sample array
        long ints = (long) count + sample;
        // + block + projected
        return (ints + block * originalDim + block * nDims) * Float.BYTES;
    }

    /** The most vectors of a segment on which {@link #useSharedIfFits} estimates the energy a W retains. */
    static final int FIT_CHECK_SAMPLE_SIZE = 1024;

    /**
     * Returns the seeded projection for a segment too small to learn W from; {@code shared} unchanged if, on a sample of
     * the segment's vectors, it retains at least {@code 1 - tolerance} of its {@link AshProjectionMatrix#retainedEnergy};
     * and otherwise a W learned as {@link #train} learns it. See {@code AshProjectionRegistry} for the sharing.
     */
    TrainedProjection useSharedIfFits(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids,
        AshProjectionMatrix shared,
        double tolerance
    ) throws IOException {
        int nDims = nDims(originalDim);
        shared.requireShape(originalDim, nDims);
        if (count < nDims * 2) {
            return seededProjection(originalDim, nDims);
        }
        // W unchanged, transposed, as encoding needs it; the check uses that transposed W too
        TrainedProjection unchanged = unchangedProjection(shared);
        double retained;
        try (Releasable ignored = reserve(sampledEnergyBytes(count, originalDim, nDims), "ash_shared_fit")) {
            retained = sampledRetainedEnergy(vectors, count, centroids, originalDim, unchanged.w(), nDims);
        }
        boolean fits = retained >= (1 - tolerance) * shared.retainedEnergy();
        logger.debug(
            "ASH shared projection check: [{}] retains [{}] of the segment's energy, [{}] of what it retained when learned, [{}]",
            shared.id(),
            retained,
            retained / shared.retainedEnergy(),
            fits ? "used" : "replaced"
        );
        return fits ? unchanged : train(vectors, count, originalDim, centroids);
    }

    /**
     * The mean fraction of a segment's vectors, centered by cluster and normalized, that the subspace of W, row-major
     * {@code (originalDim x nDims)}, retains, on up to {@link #FIT_CHECK_SAMPLE_SIZE} of them; vectors equal to their
     * centroid are left out, and 1 if all are.
     */
    double sampledRetainedEnergy(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim,
        float[] w,
        int nDims
    ) throws IOException {
        int[] sample = sampleIndices(count, Math.min(count, FIT_CHECK_SAMPLE_SIZE));
        int blockRows = Math.min(sample.length, SECOND_MOMENT_BLOCK_ROWS);
        float[] block = new float[blockRows * originalDim];
        float[] projected = new float[blockRows * nDims];
        double energy = 0;
        int directions = 0;
        for (int start = 0; start < sample.length; start += blockRows) {
            int rows = 0;
            for (int i = start; i < Math.min(sample.length, start + blockRows); i++) {
                int base = rows * originalDim;
                System.arraycopy(vectors.apply(sample[i]), 0, block, base, originalDim);
                ESVectorUtil.linearCombination(-1f, centroids.apply(sample[i]), 0, block, base, originalDim); // vector - centroid
                // a vector equal to its centroid has no direction: l2Normalize leaves it, and returns 0
                if (ESVectorUtil.l2Normalize(block, base, originalDim) > 0) {
                    rows++;
                }
            }
            if (rows > 0) {
                ESVectorUtil.matrixMultiply(block, w, rows, originalDim, nDims, projected, executor);
                for (int r = 0; r < rows; r++) {
                    energy += ESVectorUtil.dotProduct(projected, r * nDims, projected, r * nDims, nDims);
                }
                directions += rows;
            }
        }
        return directions == 0 ? 1 : energy / directions;
    }

    /**
     * Trains the projection matrix W on the given vectors and their cluster assignments.
     * <p>
     * This method consumes draws from a per-call RNG seeded with the instance's seed, so successive calls on the
     * same instance produce the same result, up to floating-point rounding: the vectorized kernels can round
     * differently depending on how they were compiled.
     * <p>
     * With fewer than twice as many vectors as projected dimensions, too few to estimate the projected subspace, the
     * projection is the random orthonormal one generated from this quantizer's seed, which is not learned and so not
     * inherited at merge. Such a segment stores only the seed, and shares the projection with every other segment that
     * uses it, rather than storing a projection learned from its few vectors, which would be as large as one learned from
     * many.
     *
     * @param vectors random-access provider of the segment's vectors by ordinal
     * @param count number of vectors in the segment
     * @param originalDim vector dimensionality
     * @param centroids cluster centroids, fetched by vector ordinal
     * @return the trained projection (W^T plus whether it was learned from enough vectors to be inherited)
     */
    TrainedProjection train(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        if (learns(count, originalDim) == false) {
            return seededProjection(originalDim, nDims(originalDim));
        }
        int nDims = nDims(originalDim);
        int trainingSize = trainingSize(count, originalDim);
        try (Releasable ignored = reserve(trainingBytes(count, originalDim, nDims, trainingSize, nTrainingIterations), "ash_train")) {
            TrainingSample sample = buildSecondMoment(vectors, count, centroids, originalDim, trainingSize);
            return learnedOrSeeded(sample, vectors, count, centroids, originalDim);
        }
    }

    /**
     * Trains W as {@link #train} does, contributing the flush's training sample to the shard's {@code accumulator} too: a
     * flush that learns its own W adds the second-moment matrix it learns W from, built once, see
     * {@link SecondMomentAccumulator#addSecondMoment}; any other deposits its sampled rows, see
     * {@link SecondMomentAccumulator#add}. If the accumulator's breaker refuses the contribution, the accumulator discards
     * itself and the flush trains all the same.
     */
    TrainedProjection trainAccumulating(
        SecondMomentAccumulator accumulator,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        if (learns(count, originalDim) == false) {
            try {
                accumulator.add(this, vectors, count, centroids);
            } catch (CircuitBreakingException e) {
                // the accumulator logged and discarded itself
            }
            return train(vectors, count, originalDim, centroids);
        }
        int nDims = nDims(originalDim);
        int trainingSize = trainingSize(count, originalDim);
        try (Releasable ignored = reserve(trainingBytes(count, originalDim, nDims, trainingSize, nTrainingIterations), "ash_train")) {
            TrainingSample sample = buildSecondMoment(vectors, count, centroids, originalDim, trainingSize);
            if (AshUtils.trace(sample.secondMoment(), originalDim) > 0) {
                try {
                    accumulator.addSecondMoment(this, sample.secondMoment(), sample.size());
                } catch (CircuitBreakingException e) {
                    // the accumulator logged and discarded itself
                }
            }
            return learnedOrSeeded(sample, vectors, count, centroids, originalDim);
        }
    }

    /**
     * Whether {@link #train} learns W from {@code count} vectors; for flushes summing their samples, see
     * {@link IvfSegmentConfig.AshConfig#sumsFlushSamples}.
     */
    private boolean learns(int count, int originalDim) {
        return method == Method.LEARNED && learns(count, originalDim, nDims(originalDim), nTrainingIterations);
    }

    /** Whether a flush or merge configured by {@code ashConfig} learns W from {@code count} vectors, see {@link #train}. */
    public static boolean learns(IvfSegmentConfig.AshConfig ashConfig, int count, int originalDim) {
        return learns(count, originalDim, ashConfig.projectedDims(originalDim), ashConfig.trainingIterations());
    }

    private static boolean learns(int count, int originalDim, int nDims, int trainingIterations) {
        return count >= nDims * 2 && (nDims != originalDim || trainingIterations != 0);
    }

    /** W learned from a segment's training sample, or the seeded projection if it has no variance to learn from. */
    private TrainedProjection learnedOrSeeded(
        TrainingSample sample,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim
    ) throws IOException {
        if (AshUtils.trace(sample.secondMoment(), originalDim) <= 0) {
            // every training vector is its own centroid: there is no variance to learn from
            return seededProjection(originalDim, nDims(originalDim));
        }
        return learnedFrom(sample, vectors, count, centroids, originalDim);
    }

    /** The number of a segment's {@code count} vectors that W is learned from: up to {@code trainingFactor x originalDim}. */
    int trainingSize(int count, int originalDim) {
        return Math.min(originalDim * trainingFactor, count);
    }

    /**
     * A new W learned from the second-moment matrix of a segment's training sample, which has at least twice as many
     * vectors as projected dimensions, so it can supply all of them.
     */
    private TrainedProjection learnedFrom(
        TrainingSample sample,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim
    ) throws IOException {
        int nDims = nDims(originalDim);
        LearnedSubspace subspace = dominantSubspace(sample.secondMoment(), originalDim, nDims);
        float[] wT = rotated(subspace.basisT(), vectors, count, centroids, originalDim, nDims);
        return newProjection(wT, originalDim, nDims, sample.size(), subspace.retainedEnergy());
    }

    /**
     * A new W learned from the second-moment matrix alone of a sample of {@code sampleSize} vectors, as a merge learns it
     * from a {@link SecondMomentAccumulator}'s sum. The sample must have at least twice as many vectors as projected dimensions,
     * and some variance.
     *
     * @throws IllegalStateException if Procrustes iterations, which need the sample's vectors, are configured
     * @throws org.elasticsearch.common.breaker.CircuitBreakingException if the breaker refuses the memory to learn it
     */
    public AshProjectionMatrix learnedFromSecondMoment(float[] secondMoment, int sampleSize, int originalDim) {
        if (nTrainingIterations != 0) {
            throw new IllegalStateException("Procrustes iterations need the training sample's vectors");
        }
        int nDims = nDims(originalDim);
        try (Releasable ignored = reserve(secondMomentLearningBytes(originalDim, nDims), "ash_learn_shared")) {
            LearnedSubspace subspace = dominantSubspace(secondMoment, originalDim, nDims);
            float[] wT = randomlyRotated(subspace.basisT(), originalDim, nDims);
            return newProjection(wT, originalDim, nDims, sampleSize, subspace.retainedEnergy()).matrix();
        }
    }

    /**
     * The orthonormal basis of the dominant {@code nDims}-dimensional subspace of a second-moment matrix, shape
     * {@code (nDims, originalDim)}, and the fraction of the matrix's energy it retains.
     */
    private record LearnedSubspace(float[] basisT, float retainedEnergy) {}

    private LearnedSubspace dominantSubspace(float[] secondMoment, int originalDim, int nDims) {
        // Only the span of the top nDims eigenvectors matters, so we iterate to a subspace rather than
        // resolving eigenvectors, and then rotate it to spread the variance over the projected coordinates.
        float[] pT = AshUtils.dominantSubspace(secondMoment, originalDim, nDims, seed, executor);
        // before rotating, which does not change it
        return new LearnedSubspace(pT, retainedFraction(secondMoment, pT, originalDim, nDims));
    }

    /**
     * Rotates the orthonormal basis {@code pT} (shape {@code (nDims, originalDim)}) into the projection W^T = R P^T.
     * The subspace is all that PCA determines; R then spreads the variance over the projected coordinates (a random
     * rotation does so on average), which the scalar quantization that follows needs. R is a random orthogonal matrix,
     * unless Procrustes iterations are configured and the projected sample has at least {@code nDims} vectors. Below
     * that the matrix whose polar factor the Procrustes step computes has rank less than {@code nDims}, and the factor
     * is not orthogonal.
     *
     * @return W^T, shape {@code (nDims, originalDim)}
     */
    private float[] rotated(
        float[] pT,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim,
        int nDims
    ) throws IOException {
        int procrustesSize = Math.min(trainingSize(count, originalDim), MAX_PROCRUSTES_SAMPLES);
        if (nTrainingIterations > 0 && procrustesSize >= nDims) {
            // Refine the rotation by Procrustes iterations on the sample projected onto the subspace
            float[] xTraining = buildTrainingMatrix(vectors, count, centroids, originalDim, procrustesSize);
            float[] p = ESVectorUtil.transposeMatrix(pT, nDims, originalDim);
            float[] w = learnedTrainingFromBasis(xTraining, p, procrustesSize, originalDim, nDims, nTrainingIterations);
            return ESVectorUtil.transposeMatrix(w, originalDim, nDims);
        }
        return randomlyRotated(pT, originalDim, nDims);
    }

    /** W^T = R P^T for a random orthogonal R generated from this quantizer's seed. */
    private float[] randomlyRotated(float[] pT, int originalDim, int nDims) {
        float[] rotation = AshUtils.randomOrthogonal(new Random(seed + 1), nDims, executor);
        return ESVectorUtil.matrixMultiply(rotation, pT, nDims, nDims, originalDim, executor);
    }

    /**
     * Warm-started training: refines an inherited projection matrix instead of learning W from
     * scratch. The {@code inherited} matrix's W^T (shape {@code (nDims, originalDim)}) is
     * used as the starting subspace, and a small number of subspace iteration steps are run against the
     * second-moment matrix of the current (merged) training data to re-fit it. The iteration keeps the span of the
     * basis but not the basis itself: it pulls the rows toward the leading eigenvectors, which undoes the inherited
     * rotation and leaves the variance concentrated in the first coordinates. So a new rotation is applied
     * afterwards, in the same way as when training from scratch (random, or refined by Procrustes iterations).
     * <p>
     * Used at merge time to recover the recall of a freshly-trained W while needing far fewer
     * iterations than training W from scratch. A refined W is a new matrix, with a new id, refit to the merged training
     * sample, whose size it records. When there is nothing to refine, the inherited matrix is returned unchanged with its
     * own id and training sample size.
     *
     * @param vectors       random-access provider of the segment's vectors by ordinal
     * @param count         number of vectors in the segment
     * @param originalDim   vector dimensionality
     * @param centroids     cluster centroids, fetched by vector ordinal
     * @param inherited     the inherited projection matrix, projecting {@code originalDim} to {@code nDims} dimensions
     * @param refineIterations most multiplications by the second-moment matrix to run
     * @return the refined projection, a new learned matrix, or the inherited matrix unchanged if there is nothing to refine
     *         it with: too few vectors, or no variance in the merged vectors. The inherited matrix is always a learned matrix
     *         (the caller only warm-starts from learned inputs), so the result is always learned.
     * @throws IllegalArgumentException if {@code inherited} does not project {@code originalDim} to this quantizer's
     *         projected dimensions, or if there is nothing to warm-start: without dimensionality reduction or Procrustes
     *         iterations, W is the seeded rotation, which merges do not inherit
     */
    TrainedProjection trainWarmStart(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids,
        AshProjectionMatrix inherited,
        int refineIterations
    ) throws IOException {
        // #160522: unlike reuseIfFits, no check of how well the refined W fits
        Refinement refinement = refine(vectors, count, originalDim, centroids, inherited, refineIterations);
        if (refinement == null) {
            return unchangedProjection(inherited);
        }
        try (refinement) {
            return warmStarted(refinement, vectors, count, centroids, originalDim);
        }
    }

    /**
     * Returns {@code candidate} unchanged if its subspace retains at least {@code 1 - retainedEnergyTolerance} of the
     * fraction it retained of its own training sample ({@link AshProjectionMatrix#retainedEnergy}) on the segment's training
     * sample, or if there is nothing to check it on: too few vectors, or no variance in them; otherwise a new W learned from
     * the sample, as {@link #train} learns it.
     * <p>
     * With dimensionality reduction, a merge keeps the W of one of its inputs this way, with its id, if W was learned from a
     * full sample ({@code trainingFactor x dims} vectors) and fits the merged vectors: on the merged training sample,
     * centered by cluster, the subspace it spans must retain at least {@code 1 - retainedEnergyTolerance} (5%, experimental)
     * of its recorded retained energy. A rotation within the subspace doesn't change the energy, and the comparison is of
     * fractions of each sample's energy, so it doesn't depend on the vectors' scale. Of several such inputs, the W used by the
     * most live vectors is checked. A W that doesn't fit, as after the distribution of the indexed data shifts, is not
     * refined, since a short refinement stays anchored to it: the merge learns a new W from its sample, as training from
     * scratch does (#160522). A shift between embedding models brings the fraction down (the flush check measured 0.51 of
     * the recorded value), and so does a shift to directions orthogonal to W's subspace, which a refinement of W would not
     * follow, as W's subspace is then nearly invariant under the merged second-moment matrix.
     * <p>
     * W is not compared with the subspace refined from it on the merged sample. That subspace is fitted to the sample it is
     * compared on, so it retains more of it than any W learned from other vectors of the same distribution: by more than 2%
     * on merges of a few thousand vectors, and on msmarco (1024 to 512 dimensions) even on full samples. Such a comparison
     * rejected W on merges of vectors W fit, each of which then learned its own, leaving a shard with many distinct W.
     * <p>
     * Otherwise a merge warm-starts from the learned input W with the most live vectors, see {@link #trainWarmStart}, or
     * trains. Without dimensionality reduction it always does: every rotation of the whole space retains all the energy, so
     * the check cannot judge it.
     */
    TrainedProjection reuseIfFits(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids,
        AshProjectionMatrix candidate,
        double retainedEnergyTolerance
    ) throws IOException {
        ReservedSample sample = trainingSample(vectors, count, originalDim, centroids, candidate, "ash_reuse");
        if (sample == null) {
            return unchangedProjection(candidate);
        }
        try (sample) {
            double retained = retainedFraction(sample.sample().secondMoment(), candidate.wT(), originalDim, nDims(originalDim));
            boolean fits = retained >= (1 - retainedEnergyTolerance) * candidate.retainedEnergy();
            logger.debug(
                "ASH reuse check: candidate [{}] retains [{}] of what it retained when learned, [{}]",
                candidate.id(),
                retained / candidate.retainedEnergy(),
                fits ? "reused" : "replaced"
            );
            return fits ? unchangedProjection(candidate) : learnedFrom(sample.sample(), vectors, count, centroids, originalDim);
        }
    }

    /** The second-moment matrix of a segment's training sample, and the number of vectors sampled. */
    record TrainingSample(float[] secondMoment, int size) {}

    /**
    /**
     * The second-moment matrix of the segment's training sample, against which an inherited matrix is checked or refined,
     * and the reservation of the memory for the training the caller does with it, which closing this releases.
     */
    private record ReservedSample(TrainingSample sample, Releasable reservation) implements Releasable {
        @Override
        public void close() {
            reservation.close();
        }
    }

    /**
     * The second-moment matrix of the segment's training sample, against which an inherited matrix is checked or refined,
     * or {@code null} if there is nothing to check or refine it with: too few vectors, or no variance in them. The memory for
     * the caller's training from it is reserved under {@code label} until the caller closes it.
     */
    private ReservedSample trainingSample(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids,
        AshProjectionMatrix inherited,
        String label
    ) throws IOException {
        assert inherited != null : "checking or refining requires a non-null inherited matrix to fall back to";
        int nDims = nDims(originalDim);

        inherited.requireShape(originalDim, nDims);
        if (nDims == originalDim && nTrainingIterations == 0) {
            // the caller checks ESNextDiskASHVectorsWriter#inheritsProjection, so this is a bug rather than input to recover from
            throw new IllegalArgumentException(
                "nothing to warm-start: without dimensionality reduction or Procrustes iterations, W is the seeded rotation"
            );
        }
        if (method != Method.LEARNED || count < nDims * 2) {
            return null;
        }

        int trainingSize = trainingSize(count, originalDim);
        Releasable reservation = reserve(trainingBytes(count, originalDim, nDims, trainingSize, nTrainingIterations), label);
        boolean sampled = false;
        try {
            TrainingSample sample = buildSecondMoment(vectors, count, centroids, originalDim, trainingSize);
            if (AshUtils.trace(sample.secondMoment(), originalDim) <= 0) {
                return null;
            }
            sampled = true;
            return new ReservedSample(sample, reservation);
        } finally {
            if (sampled == false) {
                reservation.close();
            }
        }
    }

    /**
     * The second-moment matrix of a segment's training sample, and the subspace refined against it from an inherited one's.
     * Closing it releases the memory reserved for the training that the caller does with them.
     */
    private record Refinement(float[] secondMoment, float[] refinedT, int sampleSize, Releasable reservation) implements Releasable {
        @Override
        public void close() {
            reservation.close();
        }
    }

    /**
     * Refines {@code inherited}'s subspace against the second-moment matrix of the segment's training sample, or returns
     * {@code null} if there is nothing to refine it with: too few vectors, or no variance in them.
     */
    private Refinement refine(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroids,
        AshProjectionMatrix inherited,
        int refineIterations
    ) throws IOException {
        if (refineIterations <= 0) {
            return null;
        }
        ReservedSample reserved = trainingSample(vectors, count, originalDim, centroids, inherited, "ash_refine");
        if (reserved == null) {
            return null;
        }
        boolean refined = false;
        try {
            TrainingSample sample = reserved.sample();
            // refineSubspace overwrites its starting basis, and the inherited matrix stays in use by its segment
            var subspace = AshUtils.refineSubspace(
                sample.secondMoment(),
                originalDim,
                nDims(originalDim),
                inherited.wT().clone(),
                refineIterations,
                executor
            );
            refined = true;
            return new Refinement(sample.secondMoment(), subspace, sample.size(), reserved);
        } finally {
            if (refined == false) {
                reserved.close();
            }
        }
    }

    /** The warm-started projection: the refined subspace, rotated, as a new matrix. */
    private TrainedProjection warmStarted(
        Refinement refinement,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim
    ) throws IOException {
        int nDims = nDims(originalDim);
        float retainedEnergy = retainedFraction(refinement.secondMoment(), refinement.refinedT(), originalDim, nDims);
        float[] wT = rotated(refinement.refinedT(), vectors, count, centroids, originalDim, nDims);
        return newProjection(wT, originalDim, nDims, refinement.sampleSize(), retainedEnergy);
    }

    /**
     * Samples {@code trainingSize} vectors, centers each by its cluster centroid, L2-normalizes it, and
     * accumulates {@code sum(x x^T)} as a flat row-major {@code (originalDim, originalDim)} array.
     * <p>
     * The sample is streamed through in blocks and never held whole, so the memory needed is independent
     * of {@code trainingSize}. Each sampled vector is read once and copied out, so this is safe with
     * providers that return a shared/live buffer. The sampled ordinals are visited in increasing order,
     * which keeps access to off-heap vectors close to sequential; the sum does not depend on the order.
     * <p>
     * The matrix is left unscaled: the subspace it determines is the same as for the mean.
     * <p>
     * Package-private so that tests can check it against an independent sum.
     */
    TrainingSample buildSecondMoment(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim,
        int trainingSize
    ) throws IOException {
        int[] sampleIndices = sampleIndices(count, trainingSize);
        Arrays.sort(sampleIndices);

        float[] secondMoment = new float[originalDim * originalDim];
        float[] blockProduct = new float[originalDim * originalDim];
        int blockRows = Math.min(trainingSize, SECOND_MOMENT_BLOCK_ROWS);
        float[] block = new float[blockRows * originalDim];
        float[] blockT = new float[blockRows * originalDim];

        for (int start = 0; start < trainingSize; start += blockRows) {
            int end = Math.min(start + blockRows, trainingSize);
            centeredRows(vectors, centroids, sampleIndices, start, end, originalDim, block, 0);
            secondMoment(block, end - start, originalDim, blockT, blockProduct);
            ESVectorUtil.linearCombination(1f, blockProduct, secondMoment);
        }
        return new TrainingSample(secondMoment, trainingSize);
    }

    /**
     * Writes {@code sampleSize} sampled vectors of a segment, centered and normalized as {@link #buildSecondMoment}
     * samples them, as consecutive rows of {@code dest} from row {@code destRow}.
     */
    void sampleTrainingRows(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim,
        int sampleSize,
        float[] dest,
        int destRow
    ) throws IOException {
        int[] sampleIndices = sampleIndices(count, sampleSize);
        Arrays.sort(sampleIndices);
        centeredRows(vectors, centroids, sampleIndices, 0, sampleIndices.length, originalDim, dest, destRow);
    }

    /**
     * Writes the vectors {@code indices[from, to)}, each minus its centroid and L2-normalized, as consecutive rows of
     * {@code dest} from row {@code destRow}; a vector equal to its centroid is a zero row, which adds nothing to a
     * second-moment matrix. Each vector is copied out as it is read, so this is safe with providers that return a
     * shared/live buffer.
     */
    private static void centeredRows(
        CheckedIntFunction<float[], IOException> vectors,
        CheckedIntFunction<float[], IOException> centroids,
        int[] indices,
        int from,
        int to,
        int originalDim,
        float[] dest,
        int destRow
    ) throws IOException {
        for (int i = from; i < to; i++) {
            float[] centroid = centroids.apply(indices[i]);
            float[] vector = vectors.apply(indices[i]);
            int base = (destRow + i - from) * originalDim;
            System.arraycopy(vector, 0, dest, base, originalDim);
            ESVectorUtil.linearCombination(-1f, centroid, 0, dest, base, originalDim); // row = vector - centroid
            // l2Normalize leaves a zero row as it is
            ESVectorUtil.l2Normalize(dest, base, originalDim);
        }
    }

    /** The second-moment matrix {@code sum(x x^T)} of the first {@code nRows} rows of the row-major {@code rows}. */
    float[] secondMoment(float[] rows, int nRows, int originalDim) {
        float[] secondMoment = new float[originalDim * originalDim];
        secondMoment(rows, nRows, originalDim, new float[nRows * originalDim], secondMoment);
        return secondMoment;
    }

    /** Writes {@code rows^T rows}, which is symmetric, over the first {@code nRows} rows to {@code result}. */
    private void secondMoment(float[] rows, int nRows, int originalDim, float[] rowsT, float[] result) {
        ESVectorUtil.transposeMatrix(rows, nRows, originalDim, rowsT);
        ESVectorUtil.matrixMultiplySymmetric(rowsT, rows, originalDim, nRows, result, executor);
    }

    /**
     * A vector with its precomputed squared norm
     * @param vector    The vector
     * @param normSq    Squared norm
     */
    public record VectorAndNorm(float[] vector, float normSq) {}

    /**
     * Additive correction for dot product reconstruction, per ASH paper Equation 19:
     * {@code ⟨x, μ⟩ - scale * ⟨centroid@W, code⟩ - ‖μ‖²}.
     * <p>
     * The cross-term ⟨centroid@W, code⟩ accounts for using the raw projected query Wq (Eq. 18)
     * rather than the centered query W(q-μ). At query time the scorer computes ⟨Wq, code⟩,
     * and the centroid's contribution is pre-subtracted here so no per-posting-list centroid
     * recomputation is needed during search.
     *
     * @param vecCentroidDot ⟨x, μ⟩ for the original, uncentered vector
     */
    private static float computeOffset(float vecCentroidDot, float scale, float[] code, VectorAndNorm precomputed) {
        float correction = ESVectorUtil.dotProduct(precomputed.vector(), code);
        return vecCentroidDot - precomputed.normSq() - scale * correction;
    }

    /**
     * Precomputes centroid-dependent values for a posting list. Call once per cluster,
     * then pass the result to {@link BlockEncoder#encode} for each vector in that cluster.
     *
     * @param centroid the posting list centroid, length originalDim
     * @param wT transposed projection matrix in row-major order, shape (nDims, originalDim)
     * @return precomputed values for this centroid
     */
    public static VectorAndNorm precomputeCentroid(float[] centroid, float[] wT) {
        int originalDim = centroid.length;
        int nDims = wT.length / originalDim;
        float[] centroidProjected = ESVectorUtil.matrixVectorMultiply(wT, nDims, originalDim, centroid);
        float centroidNormSq = ESVectorUtil.dotProduct(centroid, centroid);
        return new VectorAndNorm(centroidProjected, centroidNormSq);
    }

    /**
     * Creates a reusable encoder that projects and quantizes vectors a block at a time. The returned
     * encoder is tied to {@code w}, so a caller must create a new one whenever W changes.
     *
     * @param w the projection matrix W in row-major order, shape (originalDim, nDims)
     * @param originalDim the original vector dimensionality
     * @param maxBlockSize the largest block the caller gathers before encoding
     */
    public BlockEncoder newBlockEncoder(float[] w, int originalDim, int maxBlockSize) {
        return newBlockEncoder(w, originalDim, maxBlockSize, bitsPerDim <= MAX_INT8_PROJECTION_BITS);
    }

    BlockEncoder newBlockEncoder(float[] w, int originalDim, int maxBlockSize, boolean int8) {
        return int8 ? new Int8BlockEncoder(w, originalDim, maxBlockSize) : new FloatBlockEncoder(w, originalDim, maxBlockSize);
    }

    /**
     * Encodes vectors a block at a time using matrix multiplication. Subclasses differ only in how a block is
     * projected into latent space; quantization and the scale and offset derivation are shared.
     */
    public abstract sealed class BlockEncoder implements Closeable permits FloatBlockEncoder, Int8BlockEncoder {

        protected final int originalDim;
        protected final int nDims;
        protected final int maxBlockSize;
        /** The block projected into latent space, row-major (maxBlockSize x nDims). Rows are only proportional to centered @ W. */
        protected final float[] latent;
        private final float[][] codes;
        private final float[] normSqs;
        private final float[] vecCentroidDots;
        private final float[] scales;
        private final float[] offsets;
        protected int size;

        private BlockEncoder(float[] w, int originalDim, int maxBlockSize) {
            assert w.length == originalDim * nDims(originalDim)
                : "projection matrix length [" + w.length + "] does not match originalDim [" + originalDim + "]";
            this.originalDim = originalDim;
            this.nDims = w.length / originalDim;
            this.maxBlockSize = maxBlockSize;
            this.latent = new float[maxBlockSize * nDims];
            this.codes = new float[maxBlockSize][nDims];
            this.normSqs = new float[maxBlockSize];
            this.vecCentroidDots = new float[maxBlockSize];
            this.scales = new float[maxBlockSize];
            this.offsets = new float[maxBlockSize];
        }

        /**
         * Stores {@code vector - centroid} as row {@code row} of the block, in whatever form {@link #project} needs.
         *
         * @return ‖vector - centroid‖²
         */
        protected abstract float addRow(float[] vector, float[] centroid, int row);

        /**
         * Fills the first {@code size} rows of {@link #latent} with the projection of the gathered rows.
         * Only the direction of each row matters, as quantization is invariant to a positive scale on a row.
         */
        protected abstract void project();

        /** Discards the gathered block, ready for {@link #add}. */
        public void reset() {
            size = 0;
        }

        /**
         * Centers {@code vector} into the next row of the block, and records the two
         * quantities that need the original vector: ‖vector - centroid‖² and ⟨vector, centroid⟩. The
         * caller may overwrite or reuse {@code vector} as soon as this returns, so a provider handing
         * out a shared buffer stays safe across a whole block.
         */
        public final void add(float[] vector, float[] centroid) {
            assert size < maxBlockSize : "block is full";
            normSqs[size] = addRow(vector, centroid, size);
            vecCentroidDots[size] = ESVectorUtil.dotProduct(vector, centroid);
            size++;
        }

        /**
         * Projects, quantizes, and derives the scale and offset for every vector gathered since the
         * last {@link #reset}.
         *
         * @param precomputed the projected centroid and its squared norm for the posting list these
         *        vectors belong to, from {@link AsymmetricHashingQuantizer#precomputeCentroid}
         */
        public final void encode(VectorAndNorm precomputed) {
            project();

            for (int i = 0; i < size; i++) {
                float[] code = codes[i];
                int base = i * nDims;
                float codeNorm = quantizer.quantizeExact(latent, base, code, 0, nDims);
                float latentNormSq = ESVectorUtil.dotProduct(latent, base, latent, base, nDims);
                // a vector with no projection, one orthogonal to the subspace of W, contributes nothing to the projected
                // inner product, so it gets no scale
                float scale = 0;
                if (codeNorm > 0 && latentNormSq > 0) {
                    double cosine = ESVectorUtil.dotProduct(latent, base, code, 0, nDims) / (Math.sqrt(latentNormSq) * codeNorm);
                    scale = (float) (gain(cosine, GAIN_WEIGHT) * Math.sqrt(normSqs[i]) / codeNorm);
                }
                scales[i] = scale;
                offsets[i] = computeOffset(vecCentroidDots[i], scale, code, precomputed);
            }
        }

        public int size() {
            return size;
        }

        public float[] code(int i) {
            assert i < size;
            return codes[i];
        }

        public float scale(int i) {
            assert i < size;
            return scales[i];
        }

        public float offset(int i) {
            assert i < size;
            return offsets[i];
        }

        public float vecCentroidDot(int i) {
            assert i < size;
            return vecCentroidDots[i];
        }

        @Override
        public void close() {}
    }

    /** Projects with a float matrix multiply. Used where int8 rounding error is comparable to the quantization step. */
    private final class FloatBlockEncoder extends BlockEncoder {
        /** W as (originalDim x nDims), the right-operand shape the block multiply needs. */
        private final float[] w;
        /** The gathered vectors, centered and L2-normalized, row-major (maxBlockSize x originalDim). */
        private final float[] centered;

        private FloatBlockEncoder(float[] w, int originalDim, int maxBlockSize) {
            super(w, originalDim, maxBlockSize);
            this.w = w;
            this.centered = new float[maxBlockSize * originalDim];
        }

        @Override
        protected float addRow(float[] vector, float[] centroid, int row) {
            int originalDim = vector.length;
            int outOffset = row * originalDim;
            for (int d = 0; d < originalDim; d++) {
                centered[outOffset + d] = vector[d] - centroid[d];
            }
            return ESVectorUtil.l2Normalize(centered, outOffset, originalDim);
        }

        @Override
        protected void project() {
            // round the rows up to next multiple of 8 so the matrix multiply doesn't have to deal with row tails
            // maxBlockSize can vary in tests
            int roundedSize = Math.min(maxBlockSize, (size + 7) & ~7);
            ESVectorUtil.matrixMultiply(centered, w, roundedSize, originalDim, nDims, latent, executor);
        }
    }

    /**
     * Projects with an int8 matrix multiply, which is exact in int32 and faster than the float multiply.
     * W is scaled per column and each gathered row by its own maximum. A per-row scale does not change
     * the quantized code, so rows are not normalized and the row scale is not kept. The per-column scale
     * does change the row's shape, so it is applied when converting the integer products to floats.
     */
    private final class Int8BlockEncoder extends BlockEncoder {

        private static final float INT8_MAX = Byte.MAX_VALUE;

        private static byte toInt8(float value, float inverseScale) {
            // use [-MAX, MAX] so it's symmetric
            return (byte) Math.clamp(Math.round(value * inverseScale), -INT8_MAX, INT8_MAX);
        }

        // matrix mult may be multi-threaded, so arena needs to be shared
        private final Arena arena = Arena.ofShared();
        // quantized version of W
        private final MemorySegment wq;
        // dequantization scale of each column of W, 0 for an all-zero column. */
        private final float[] wScales;
        // gathered vectors, centered and quantized to int8, row-major (maxBlockSize x originalDim). */
        private final MemorySegment centeredQ;
        // temp bytes for a new row to be added to centeredQ
        private final byte[] rowBytes;
        // scratch array for storing element distances in addRow */
        private final float[] diff;
        // result array of the int matrix multiply
        private final MemorySegment product;
        private final int[] productBuffer;

        private Int8BlockEncoder(float[] w, int originalDim, int maxBlockSize) {
            super(w, originalDim, maxBlockSize);

            // record the scale for each column of W
            this.wScales = new float[nDims];
            for (int l = 0; l < originalDim; l++) {
                for (int j = 0; j < nDims; j++) {
                    wScales[j] = Math.max(wScales[j], Math.abs(w[l * nDims + j]));
                }
            }
            for (int j = 0; j < nDims; j++) {
                wScales[j] /= INT8_MAX;
            }

            // byte version of W, scaled per-column
            byte[] wqBytes = new byte[w.length];
            for (int l = 0; l < originalDim; l++) {
                for (int j = 0; j < nDims; j++) {
                    wqBytes[l * nDims + j] = toInt8(w[l * nDims + j], wScales[j] == 0 ? 0 : 1 / wScales[j]);
                }
            }
            this.wq = arena.allocate(w.length);
            MemorySegment.copy(wqBytes, 0, wq, ValueLayout.JAVA_BYTE, 0, w.length);

            this.centeredQ = arena.allocate((long) maxBlockSize * originalDim);
            this.rowBytes = new byte[originalDim];
            this.diff = new float[originalDim];
            this.product = arena.allocate((long) maxBlockSize * nDims * Integer.BYTES, Integer.BYTES);
            this.productBuffer = new int[nDims];
        }

        @Override
        protected float addRow(float[] vector, float[] centroid, int row) {
            float max = 0;
            float dot = 0;
            for (int d = 0; d < originalDim; d++) {
                float v = vector[d] - centroid[d];
                diff[d] = v;
                dot = Math.fma(v, v, dot);
                max = Math.max(max, Math.abs(v));
            }
            float inverseScale = max == 0 ? 0 : INT8_MAX / max;

            for (int d = 0; d < originalDim; d++) {
                rowBytes[d] = toInt8(diff[d], inverseScale);
            }
            MemorySegment.copy(rowBytes, 0, centeredQ, ValueLayout.JAVA_BYTE, (long) row * originalDim, originalDim);

            return dot;
        }

        @Override
        protected void project() {
            // round the rows up to nearest 8, same as floats
            int roundedSize = Math.min(maxBlockSize, (size + 7) & ~7);
            ESVectorUtil.matrixMultiplyI8(centeredQ, wq, roundedSize, originalDim, nDims, product, executor);

            // scale the multiply results back to floats
            // copy to an array, then iterate through the array for speed
            for (int i = 0; i < size; i++) {
                int base = i * nDims;
                MemorySegment.copy(product, ValueLayout.JAVA_INT, (long) base * Integer.BYTES, productBuffer, 0, nDims);
                for (int j = 0; j < nDims; j++) {
                    latent[base + j] = productBuffer[j] * wScales[j];
                }
            }
        }

        @Override
        public void close() {
            arena.close();
        }
    }

    /**
     * Samples {@code trainingSize} vectors, centers each by its cluster centroid, L2-normalizes it,
     * and returns them as a flat row-major {@code (trainingSize, originalDim)} array. Reads each
     * sampled vector once from {@code vectors} and copies it out, so it is safe with providers that
     * return a shared/live buffer.
     */
    private float[] buildTrainingMatrix(
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids,
        int originalDim,
        int trainingSize
    ) throws IOException {
        int[] sampleIndices = sampleIndices(count, trainingSize);
        float[] xTraining = new float[trainingSize * originalDim];
        for (int i = 0; i < trainingSize; i++) {
            int srcIdx = sampleIndices[i];
            float[] centroid = centroids.apply(srcIdx);
            float[] vector = vectors.apply(srcIdx);
            int base = i * originalDim;
            for (int d = 0; d < originalDim; d++) {
                xTraining[base + d] = vector[d] - centroid[d];
            }
            ESVectorUtil.l2Normalize(xTraining, base, originalDim);
        }
        return xTraining;
    }

    /**
     * Runs the iterative Procrustes refinement starting from a given orthonormal basis {@code p}
     * (shape {@code (originalDim, nDims)}), returning the learned projection matrix W = P @ R.
     * <p>
     * Used by {@link #train} when {@code nTrainingIterations} is positive, with the PCA subspace as the basis.
     */
    private float[] learnedTrainingFromBasis(float[] xTraining, float[] p, int nTraining, int originalDim, int nDims, int nIterations) {
        // Project training data: X_ld = xTraining @ P (nTraining x nDims)
        float[] xLd = ESVectorUtil.matrixMultiply(xTraining, p, nTraining, originalDim, nDims, executor);

        // Pre-transpose X_ld so that X_ld^T @ X_enc can use sequential memory access
        float[] xLdT = ESVectorUtil.transposeMatrix(xLd, nTraining, nDims);

        // Initialize random M (nDims x nDims)
        float[] m = AshUtils.randomGaussians(new Random(seed), nDims * nDims);

        // Iterative Procrustes
        float[] r = new float[nDims * nDims];
        float[] xTransformed = new float[nTraining * nDims];
        AshSphericalScalarQuantizer.QuantizeResult qr = new AshSphericalScalarQuantizer.QuantizeResult(nTraining, nDims);

        for (int epoch = 0; epoch <= nIterations; epoch++) {
            // R = procrustes(M)
            AshUtils.procrustes(m, nDims, r, executor);

            if (epoch < nIterations) {
                // X_transformed = X_ld @ R (nTraining x nDims)
                ESVectorUtil.matrixMultiply(xLd, r, nTraining, nDims, nDims, xTransformed, executor);
                // Quantize
                quantizer.encode(xTransformed, nTraining, nDims, qr);
                float[] xEnc = qr.centeredCodes();
                float[] codeNorms = qr.codeNorms();
                // Normalize encoded: xEnc[i] /= codeNorms[i]
                for (int i = 0; i < nTraining; i++) {
                    if (codeNorms[i] > 0) {
                        float inv = 1.0f / codeNorms[i];
                        int base = i * nDims;
                        for (int j = 0; j < nDims; j++) {
                            xEnc[base + j] *= inv;
                        }
                    }
                }
                // M = X_ld^T @ X_enc (nDims x nDims) — uses pre-transposed X_ld for sequential access
                ESVectorUtil.matrixMultiply(xLdT, xEnc, nDims, nTraining, nDims, m, executor);
            }
        }

        // W = P @ R (originalDim x nDims)
        return ESVectorUtil.matrixMultiply(p, r, originalDim, nDims, nDims, executor);
    }

    /**
     * Returns an array of {@code sampleSize} distinct indices in [0, n), chosen via a
     * Fisher-Yates partial shuffle seeded with this quantizer's seed. If {@code sampleSize >= n}
     * the returned array is just [0, n) in order.
     */
    private int[] sampleIndices(int n, int sampleSize) {
        int[] indices = new int[n];
        Arrays.setAll(indices, IntUnaryOperator.identity());
        if (sampleSize >= n) {
            return indices;
        }
        Random rng = new Random(seed);
        for (int i = 0; i < sampleSize; i++) {
            int j = i + rng.nextInt(n - i);
            int tmp = indices[i];
            indices[i] = indices[j];
            indices[j] = tmp;
        }
        return Arrays.copyOf(indices, sampleSize);
    }

}
