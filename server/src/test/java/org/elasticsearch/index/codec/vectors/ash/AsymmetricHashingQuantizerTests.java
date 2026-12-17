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
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests for the core ASH algorithm components: subspace training, quantizers, and the full pipeline.
 */
public class AsymmetricHashingQuantizerTests extends ESTestCase {

    private static ExecutorService executor;

    @BeforeClass
    public static void setup() {
        executor = Executors.newFixedThreadPool(16);
    }

    @AfterClass
    public static void stop() {
        executor.close();
    }

    private TaskExecutor executor() {
        return randomBoolean() ? new TaskExecutor(executor) : null;
    }

    public void testProcrustesOrthogonal() {
        // Procrustes of a random matrix should return orthogonal matrix (R^T R = I)
        int k = 5;
        float[] m = AshUtils.randomGaussians(random(), k * k);
        float[] r = new float[k * k];
        AshUtils.procrustes(m, k, r, executor());
        // Check R^T R ~= I
        for (int i = 0; i < k; i++) {
            for (int j = 0; j < k; j++) {
                float dot = 0;
                for (int l = 0; l < k; l++) {
                    dot = Math.fma(r[l * k + i], r[l * k + j], dot);
                }
                float expected = (i == j) ? 1.0f : 0.0f;
                assertEquals(expected, dot, 1e-4f);
            }
        }
    }

    public void testProcrustesIsOrthogonalAndKeepsTheObjective() {
        // M = U diag(s) V^T with a known spectrum, so the exact polar factor U V^T and its objective sum(s) are known. The
        // singular values fall from 1 to 1e-3, as they do for the matrices the Procrustes loop works on, and it is the small
        // ones that take Newton-Schulz the most steps to bring up to 1
        int k = 128;
        float[] u = AshUtils.randomOrthogonal(random(), k, executor());
        float[] v = AshUtils.randomOrthogonal(random(), k, executor());
        double[] s = new double[k];
        double sumOfSingularValues = 0;
        for (int i = 0; i < k; i++) {
            s[i] = Math.pow(1e-3, i / (double) (k - 1));
            sumOfSingularValues += s[i];
        }
        float[] m = new float[k * k];
        float[] exact = new float[k * k];
        for (int a = 0; a < k; a++) {
            for (int b = 0; b < k; b++) {
                double polar = 0;
                double matrix = 0;
                for (int i = 0; i < k; i++) {
                    double product = (double) u[a * k + i] * v[b * k + i];
                    polar += product;
                    matrix += product * s[i];
                }
                exact[a * k + b] = (float) polar;
                m[a * k + b] = (float) matrix;
            }
        }

        float[] r = new float[k * k];
        AshUtils.procrustes(m, k, r, executor());

        // R^T R = I, to the tolerance the iteration stops at
        double worstOffOrthogonal = 0;
        for (int i = 0; i < k; i++) {
            for (int j = 0; j < k; j++) {
                double dot = 0;
                for (int l = 0; l < k; l++) {
                    dot += (double) r[l * k + i] * r[l * k + j];
                }
                worstOffOrthogonal = Math.max(worstOffOrthogonal, Math.abs(dot - (i == j ? 1 : 0)));
            }
        }
        assertThat("distance of R^T R from I", worstOffOrthogonal, lessThan(2.0 * AshUtils.ORTHOGONALITY_TOLERANCE));
        // the objective tr(R^T M) is that of the exact polar factor, which maximizes it over all orthogonal matrices
        double objective = 0;
        double worstDifference = 0;
        for (int i = 0; i < k * k; i++) {
            objective += (double) r[i] * m[i];
            worstDifference = Math.max(worstDifference, Math.abs(r[i] - exact[i]));
        }
        assertEquals("objective relative to the exact polar factor's", 1.0, objective / sumOfSingularValues, 1e-5);
        assertThat("largest entry of R minus the exact polar factor", worstDifference, lessThan(2e-3));
    }

    public void testProcrustesOfAWellConditionedMatrixIsOrthogonal() {
        int k = 96;
        float[] m = AshUtils.randomGaussians(random(), k * k);
        float[] r = new float[k * k];

        AshUtils.procrustes(m, k, r, executor());

        // The columns of R, since the iteration bounds the largest entry of R^T R - I. Nothing bounds R R^T, which for a
        // random matrix can be about three times worse and made this test fail for about one seed in a thousand
        assertOrthonormalRows(ESVectorUtil.transposeMatrix(r, k, k), k, k, 2.0f * AshUtils.ORTHOGONALITY_TOLERANCE);
    }

    public void testProcrustesDoesNotStopWhileASmallSingularValueIsBeingBroughtUp() {
        // M = I - 0.99 s s^T with s spread evenly over the coordinates has one singular value of 0.01, along s, and all the
        // others 1, so its exact polar factor is I. The largest entry of X^T X - I stays at about 1 / k while that singular
        // value is brought up, which at k = 1024 is below a stopping gate of 1e-3: stopping on "the error stopped
        // decreasing" there returned the matrix with the singular value still at 0.01
        int k = 1024;
        float[] s = new float[k];
        Arrays.fill(s, (float) (1.0 / Math.sqrt(k)));
        float[] m = new float[k * k];
        for (int i = 0; i < k; i++) {
            for (int j = 0; j < k; j++) {
                m[i * k + j] = (i == j ? 1f : 0f) - 0.99f * s[i] * s[j];
            }
        }
        float[] r = new float[k * k];

        AshUtils.procrustes(m, k, r, executor());

        // R is symmetric here, so R s is the singular value of R along s times s
        float[] rs = ESVectorUtil.matrixVectorMultiply(r, k, k, s);
        double singularValue = Math.sqrt(ESVectorUtil.dotProduct(rs, rs));
        assertThat("singular value of R along the direction that was small", singularValue, greaterThan(0.9));
    }

    public void testRandomOrthogonal() {
        int n = 5;
        float[] r = AshUtils.randomOrthogonal(random(), n, executor());
        assertOrthonormalRows(r, n, n, 1e-4f);
    }

    public void testDominantSubspaceOfDiagonalMatrix() {
        // Second-moment matrix with descending diagonal: the dominant 2-d subspace is the first two axes
        int n = 4;
        int k = 2;
        float[] c = new float[n * n];
        c[0 * n + 0] = 16f;
        c[1 * n + 1] = 9f;
        c[2 * n + 2] = 4f;
        c[3 * n + 3] = 1f;

        float[] bT = AshUtils.dominantSubspace(c, n, k, 42L, executor());
        assertEquals(k * n, bT.length);
        assertOrthonormalRows(bT, k, n, 1e-4f);
        for (int j = 0; j < k; j++) {
            // all of each basis vector's energy sits in the first two coordinates
            float inSpan = bT[j * n] * bT[j * n] + bT[j * n + 1] * bT[j * n + 1];
            assertEquals("row " + j + " leaves the dominant subspace", 1f, inSpan, 1e-3f);
        }
    }

    public void testDominantSubspaceRecoversPlantedSubspace() {
        int n = 64;
        int rank = 8;
        float[] planted = VectorTestUtils.plantedSubspace(random(), n, rank);
        // C = 10 * sum(u u^T) + 0.01 * I: a clear gap, so the planted subspace is the dominant one
        float[] c = new float[n * n];
        for (int u = 0; u < rank; u++) {
            for (int i = 0; i < n; i++) {
                for (int j = 0; j < n; j++) {
                    c[i * n + j] += 10f * planted[u * n + i] * planted[u * n + j];
                }
            }
        }
        for (int i = 0; i < n; i++) {
            c[i * n + i] += 0.01f;
        }

        float[] bT = AshUtils.dominantSubspace(c, n, rank, randomLong(), executor());
        assertOrthonormalRows(bT, rank, n, 1e-3f);
        assertThat(capturedEnergy(planted, rank, bT, rank, n), greaterThan(rank - 1e-2f));
    }

    public void testOrthonormalizeRowsKeepsSpan() {
        // more rows than one block, so the blocked path with its inter-block projections is exercised
        int n = 300;
        int k = AshUtils.ORTHONORMALIZE_BLOCK + 72;
        float[] original = AshUtils.randomGaussians(random(), k * n);
        float[] rows = original.clone();

        AshUtils.orthonormalizeRows(rows, n, k, executor());

        assertOrthonormalRows(rows, k, n, 1e-4f);
        // every original row lies in the span of the result: projecting onto it keeps the whole norm
        for (int i = 0; i < k; i++) {
            float[] row = Arrays.copyOfRange(original, i * n, (i + 1) * n);
            float[] coordinates = ESVectorUtil.matrixVectorMultiply(rows, k, n, row);
            float norm = ESVectorUtil.dotProduct(row, row);
            assertEquals("row " + i + " left the span", norm, ESVectorUtil.dotProduct(coordinates, coordinates), norm * 1e-4f);
        }
        // and the leading rows still span what the leading original rows spanned
        int leading = 10;
        float[] leadingRows = Arrays.copyOf(rows, leading * n);
        for (int i = 0; i < leading; i++) {
            float[] row = Arrays.copyOfRange(original, i * n, (i + 1) * n);
            float[] coordinates = ESVectorUtil.matrixVectorMultiply(leadingRows, leading, n, row);
            float norm = ESVectorUtil.dotProduct(row, row);
            assertEquals("leading row " + i, norm, ESVectorUtil.dotProduct(coordinates, coordinates), norm * 1e-4f);
        }
    }

    public void testOrthonormalizeRowsOfNearlyParallelRows() {
        // what repeated multiplication by a second-moment matrix produces: every row is dominated by the same direction
        int n = 512;
        int k = AshUtils.ORTHONORMALIZE_BLOCK * 2 + 30;
        float[] common = AshUtils.randomGaussians(random(), n);
        float[] rows = AshUtils.randomGaussians(random(), k * n);
        for (int i = 0; i < k; i++) {
            ESVectorUtil.linearCombination(300f, common, 0, rows, i * n, n);
        }

        AshUtils.orthonormalizeRows(rows, n, k, executor());

        assertOrthonormalRows(rows, k, n, 1e-3f);
    }

    public void testDominantSubspaceOfSlowlyDecayingSpectrum() {
        // eigenvalues 0.97^i: no clear gap at k, like the edge of the subspace in real embeddings. The subspace is not
        // resolved there, but the energy it captures must be close to the best possible
        int n = 128;
        int k = 32;
        float[] c = new float[n * n];
        double total = 0;
        double best = 0;
        for (int i = 0; i < n; i++) {
            double lambda = Math.pow(0.97, i);
            c[i * n + i] = (float) lambda;
            total += lambda;
            if (i < k) {
                best += lambda;
            }
        }

        float[] bT = AshUtils.dominantSubspace(c, n, k, randomLong(), executor());

        assertOrthonormalRows(bT, k, n, 1e-3f);
        double captured = 0;
        for (int j = 0; j < k; j++) {
            for (int i = 0; i < n; i++) {
                captured += (double) c[i * n + i] * bT[j * n + i] * bT[j * n + i];
            }
        }
        assertThat("captured energy fraction", captured / total, greaterThan(best / total - 2e-3));
    }

    public void testRefineSubspaceWithSingleMultiplyIsOrthonormal() {
        int n = 40;
        int k = 10;
        float[] planted = VectorTestUtils.plantedSubspace(random(), n, k);
        float[] c = new float[n * n];
        for (int u = 0; u < k; u++) {
            for (int i = 0; i < n; i++) {
                for (int j = 0; j < n; j++) {
                    c[i * n + j] += planted[u * n + i] * planted[u * n + j];
                }
            }
        }
        float[] start = AshUtils.randomGaussians(random(), k * n);
        AshUtils.orthonormalizeRows(start, n, k, executor());

        float[] refined = AshUtils.refineSubspace(c, n, k, start, 1, executor()).basisT();

        assertOrthonormalRows(refined, k, n, 1e-4f);
    }

    public void testMaxProjectedDims() {
        final int maxDims = 1024;
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            maxDims,
            1,
            AsymmetricHashingQuantizer.Method.RANDOM,
            0,
            1,
            42L,
            executor()
        );

        assertThat(quantizer.nDims(128), equalTo(64));
        assertThat(quantizer.nDims(1024), equalTo(512));
        assertThat(quantizer.nDims(2046), equalTo(1023));
        assertThat(quantizer.nDims(2048), equalTo(maxDims));
        assertThat(quantizer.nDims(2050), equalTo(maxDims));
        assertThat(quantizer.nDims(4096), equalTo(maxDims));
    }

    public void testReconstructedDotProductApproximatesTrueDotProduct() throws IOException {
        /* With no dimensionality reduction (projectedDimsFraction=1.0, so nDims == originalDim and W
         * is a random orthogonal matrix), the only source of reconstruction error is the quantization of the residual
         * (vector - centroid). This isolates the quantizer's fidelity, matching the near-linear ⟨q, x⟩ ~ ⟨q, quant(x)⟩
         * relationship reported for ASH (see https://arxiv.org/pdf/2606.07870, Figure 4 and the
         * surrounding "estimator bias" discussion, which notes the fit is not exact -- there's a
         * small, bitsPerDim-dependent bias -- but the pairs are tightly clustered around the line).
         *
         * Thresholds below are about 1.5x the maximum relative RMSE observed over 1000 seeds
         * (1.17 for 1 bit, 0.62 for 2 bits, 0.17 for 4 bits). At 1 bit the error is larger than the dot products
         * themselves, so that threshold only guards against regressions; the format tests check the recall it gives.
         */
        int dim = 128;
        int nVectors = 200;
        // does not divide nVectors, so each run encodes full blocks and one partial block
        int maxBlockSize = 32;

        record Config(int bitsPerDim, double relRmseThreshold) {}

        for (var config : List.of(new Config(1, 1.75), new Config(2, 0.9), new Config(4, 0.3))) {
            AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
                1.0f,
                Integer.MAX_VALUE,
                config.bitsPerDim(),
                AsymmetricHashingQuantizer.Method.RANDOM,
                0,
                1,
                42L,
                executor()
            );
            var w = train(quantizer, new float[][] { new float[dim] }, i -> new float[dim]);
            int nDims = quantizer.nDims(dim); // == dim since projectedDimsFraction=1.0

            float[] centroid = AshUtils.randomGaussians(random(), dim);
            float[] query = AshUtils.randomGaussians(random(), dim);
            float[][] vectors = new float[nVectors][];
            for (int i = 0; i < nVectors; i++) {
                vectors[i] = AshUtils.randomGaussians(random(), dim);
                // center the vector around the centroid
                for (int d = 0; d < dim; d++) {
                    vectors[i][d] += centroid[d];
                }
            }

            // Raw query projection: qt = wT @ query
            float[] qt = ESVectorUtil.matrixVectorMultiply(w.wT(), nDims, dim, query);
            float queryDotCentroid = ESVectorUtil.dotProduct(query, centroid, dim);
            AsymmetricHashingQuantizer.VectorAndNorm precomputed = AsymmetricHashingQuantizer.precomputeCentroid(centroid, w.wT());

            try (AsymmetricHashingQuantizer.BlockEncoder encoder = quantizer.newBlockEncoder(w.w(), dim, maxBlockSize)) {
                double sumSqErr = 0;
                double sumSqTrue = 0;
                for (int start = 0; start < nVectors; start += maxBlockSize) {
                    int blockSize = Math.min(maxBlockSize, nVectors - start);
                    encoder.reset();
                    for (int j = 0; j < blockSize; j++) {
                        encoder.add(vectors[start + j], centroid);
                    }
                    encoder.encode(precomputed);

                    for (int j = 0; j < blockSize; j++) {
                        float trueDot = ESVectorUtil.dotProduct(query, vectors[start + j], dim);

                        float reconstructed = referenceScore(
                            qt,
                            queryDotCentroid,
                            encoder.code(j),
                            nDims,
                            encoder.scale(j),
                            encoder.offset(j)
                        );

                        double err = reconstructed - trueDot;
                        sumSqErr += err * err;
                        sumSqTrue += (double) trueDot * trueDot;
                    }
                }
                double relRmse = Math.sqrt(sumSqErr / sumSqTrue);
                assertThat("bitsPerDim=" + config.bitsPerDim() + " relative RMSE too high", relRmse, lessThan(config.relRmseThreshold()));
            }
        }
    }

    public void testTooFewVectorsAreNotLearned() throws IOException {
        // With only 2 vectors and nDims=4, too few to estimate the projected subspace, the projection is the seeded random
        // one, reported as not learned
        int dim = 16;
        float[][] vectors = {
            { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 },
            { 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1 } };
        float[][] centroids = { new float[dim] };
        int[] assignments = { 0, 0 };

        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroids[assignments[i]];

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.25f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );

        AsymmetricHashingQuantizer.TrainedProjection trained = quantizer.train(ord -> vectors[ord], vectors.length, dim, centroidGetter);
        assertNotNull(trained.wT());
        int nDims = quantizer.nDims(dim);
        assertEquals(dim * nDims, trained.wT().length);
        // Too few vectors for the projection to be inherited/warm-started at merge
        assertFalse(trained.learned());
        // nor is it learned from them: it is the seeded projection, stored as its seed and shared with other segments
        assertThat(trained.matrix().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        assertEquals(0, trained.matrix().trainingSampleSize());
        assertEquals(AshProjectionMatrix.seeded(dim, nDims, 42L, executor()).id(), trained.matrix().id());
    }

    public void testTrainReportsLearnedFlag() throws IOException {
        int dim = 16;
        int nVectors = 200;
        float[][] vectors = new float[nVectors][dim];
        for (int i = 0; i < nVectors; i++) {
            vectors[i] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        float[] centroid = new float[dim];
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroid;

        // Method.RANDOM always yields a non-learned matrix.
        AsymmetricHashingQuantizer randomQuantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.RANDOM,
            0,
            10,
            42L,
            executor()
        );
        assertFalse(randomQuantizer.train(ord -> vectors[ord], nVectors, dim, centroidGetter).learned());

        // Method.LEARNED with enough vectors yields a genuinely learned matrix.
        AsymmetricHashingQuantizer learnedQuantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        assertTrue(learnedQuantizer.train(ord -> vectors[ord], nVectors, dim, centroidGetter).learned());

        // Method.LEARNED with too few vectors falls back to random and reports not-learned.
        assertFalse(learnedQuantizer.train(ord -> vectors[ord], 1, dim, centroidGetter).learned());
    }

    public void testTrainRecoversPlantedSubspace() throws IOException {
        int dim = 32;
        int rank = 8;
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        float[] centroid = new float[dim];

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.25f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        var trained = train(quantizer, vectors, i -> centroid);

        int nDims = quantizer.nDims(dim);
        assertEquals(rank, nDims);
        assertTrue(trained.learned());
        assertEquals(dim * nDims, trained.wT().length);
        assertOrthonormalRows(trained.wT(), nDims, dim, 1e-3f);
        for (int i = 0; i < dim; i++) {
            for (int j = 0; j < nDims; j++) {
                assertEquals(trained.wT()[j * dim + i], trained.w()[i * nDims + j], 0f);
            }
        }
        assertThat(capturedEnergy(planted, rank, trained.wT(), nDims, dim), greaterThan(rank * 0.99f));
    }

    public void testTrainWarmStartKeepsPlantedSubspace() throws IOException {
        int dim = 32;
        int rank = 8;
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        float[] centroid = new float[dim];
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroid;

        int trainingFactor = 10;
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.25f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            trainingFactor,
            42L,
            executor()
        );
        var inheritedProjection = train(quantizer, vectors, centroidGetter);
        assertEquals(Math.min(dim * trainingFactor, vectors.length), inheritedProjection.matrix().trainingSampleSize());
        assertEquals("a trained matrix gets a random UUID", 4, inheritedProjection.matrix().id().version());
        // an inherited sample size no sample in this test has, so that keeping it rather than the merged one would show
        int mergedSampleSize = Math.min(dim * trainingFactor, vectors.length);
        int inheritedSampleSize = mergedSampleSize + 1;
        AshProjectionMatrix inheritedMatrix = AshProjectionMatrix.of(
            inheritedProjection.wT(),
            dim,
            rank,
            UUID.randomUUID(),
            inheritedSampleSize,
            0f
        );
        float[] inherited = inheritedMatrix.wT();
        float[] inheritedCopy = inherited.clone();

        var refined = quantizer.trainWarmStart(ord -> vectors[ord], vectors.length, dim, centroidGetter, inheritedMatrix, 2);

        assertArrayEquals("the inherited matrix is owned by the caller and must not be modified", inheritedCopy, inherited, 0f);
        assertTrue(refined.learned());
        assertNotEquals("a refined matrix is a new matrix", inheritedMatrix.id(), refined.matrix().id());
        assertEquals("refit to the merged sample", mergedSampleSize, refined.matrix().trainingSampleSize());
        assertOrthonormalRows(refined.wT(), rank, dim, 1e-3f);
        assertThat(capturedEnergy(planted, rank, refined.wT(), rank, dim), greaterThan(rank * 0.99f));
    }

    public void testTrainWithProcrustesIterationsKeepsTheSubspace() throws IOException {
        // The Procrustes iterations only rotate within the PCA subspace, so the subspace is what it is without them
        int dim = 32;
        int rank = 8;
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        float[] centroid = new float[dim];

        for (int iterations : new int[] { 1, 3 }) {
            AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
                0.25f,
                Integer.MAX_VALUE,
                2,
                AsymmetricHashingQuantizer.Method.LEARNED,
                iterations,
                10,
                42L,
                executor()
            );
            var trained = train(quantizer, vectors, i -> centroid);

            int nDims = quantizer.nDims(dim);
            assertTrue(trained.learned());
            assertEquals(dim * nDims, trained.wT().length);
            assertOrthonormalRows(trained.wT(), nDims, dim, 1e-3f);
            for (int i = 0; i < dim; i++) {
                for (int j = 0; j < nDims; j++) {
                    assertEquals(trained.wT()[j * dim + i], trained.w()[i * nDims + j], 0f);
                }
            }
            assertThat("iterations=" + iterations, capturedEnergy(planted, rank, trained.wT(), nDims, dim), greaterThan(rank * 0.99f));
        }
    }

    public void testNegativeProcrustesIterationsAreRejected() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new AsymmetricHashingQuantizer(
                0.5f,
                Integer.MAX_VALUE,
                2,
                AsymmetricHashingQuantizer.Method.LEARNED,
                -1,
                10,
                42L,
                executor()
            )
        );
    }

    public void testTrainWithoutDimensionalityReductionIsRotation() throws IOException {
        int dim = 16;
        float[][] vectors = new float[200][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        float[] centroid = new float[dim];

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            1.0f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        var trained = train(quantizer, vectors, i -> centroid);

        assertFalse("nothing is learned into a full-dimension rotation, and merges do not inherit it", trained.learned());
        assertEquals("a random rotation is not learned from a sample", 0, trained.matrix().trainingSampleSize());
        assertThat(
            "the rotation is seeded, so segments store only its seed",
            trained.matrix().kind(),
            equalTo(AshProjectionMatrix.Kind.SEEDED)
        );
        assertOrthonormalRows(trained.wT(), dim, dim, 1e-4f);
    }

    public void testLearnedFlagNeedsTwiceAsManyVectorsAsProjectedDimensions() throws IOException {
        int dim = 32;
        int rank = 4;
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, rank, 40, planted);
        float[] centroid = new float[dim];
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroid;
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        int nDims = quantizer.nDims(dim);

        // below twice as many vectors as projected dimensions, the seeded projection, which is not learned
        var belowBoundary = quantizer.train(ord -> vectors[ord], 2 * nDims - 1, dim, centroidGetter);
        assertFalse(belowBoundary.learned());
        assertThat(belowBoundary.matrix().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        var atBoundary = quantizer.train(ord -> vectors[ord], 2 * nDims, dim, centroidGetter);
        assertTrue(atBoundary.learned());
        assertThat(atBoundary.matrix().kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        // a single vector has nothing to learn from either
        var tiny = quantizer.train(ord -> vectors[ord], 1, dim, centroidGetter);
        assertFalse(tiny.learned());
        assertOrthonormalRows(tiny.wT(), nDims, dim, 1e-4f);
    }

    public void testOrthonormalizeRowsDoesNotDependOnTheExecutor() {
        // seeded projections are generated by whichever executor first needs them, so the result must not depend on it.
        // Both multiplies that project rows off earlier blocks need over 512 columns, the columns of the rows of earlier
        // blocks and the original dimensions, for every vectorization backend to split them into tasks
        int n = randomIntBetween(1040, 1200);
        int k = randomIntBetween(660, 800);
        long seed = randomLong();
        float[] onCallingThread = AshUtils.randomGaussians(new Random(seed), n * k);
        AshUtils.orthonormalizeRows(onCallingThread, n, k, null);
        float[] parallel = AshUtils.randomGaussians(new Random(seed), n * k);
        AtomicInteger tasks = new AtomicInteger();
        AshUtils.orthonormalizeRows(parallel, n, k, new TaskExecutor(task -> {
            tasks.incrementAndGet();
            executor.execute(task);
        }));
        assertThat("the executor ran tasks", tasks.get(), greaterThan(0));
        assertThat(parallel, equalTo(onCallingThread));
    }

    public void testOrthonormalizeRowsRepairsRowsInTheSpanOfEarlierOnes() {
        // Axis vectors are exactly representable, so duplicates of earlier rows cancel to exactly zero when projected off.
        // Small blocks put the duplicates in blocks other than the one holding the row they duplicate
        int n = 64;
        int k = 20;
        float[] rows = new float[k * n];
        for (int i = 0; i < k; i++) {
            rows[i * n + (i % 3)] = 1f;
        }
        // and some zero rows
        Arrays.fill(rows, 7 * n, 8 * n, 0f);
        Arrays.fill(rows, 13 * n, 14 * n, 0f);

        AshUtils.orthonormalizeRows(rows, n, k, 4, executor());

        assertOrthonormalRows(rows, k, n, 1e-4f);
        // the first three rows are the first three axes, and keep spanning them
        float[] axes = new float[3 * n];
        for (int i = 0; i < 3; i++) {
            axes[i * n + i] = 1f;
        }
        assertThat(capturedEnergy(axes, 3, Arrays.copyOf(rows, 3 * n), 3, n), greaterThan(3 - 1e-4f));
    }

    public void testTrainWithExactlyRankDeficientDataIsOrthonormal() throws IOException {
        // exactly representable vectors: three distinct axes, and then a single axis repeated. Rounding can give no
        // direction to the dimensions the data does not span
        int dim = 64;
        float[] zero = new float[dim];
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        int nDims = quantizer.nDims(dim);
        float[][] axes = new float[3][dim];
        for (int i = 0; i < 3; i++) {
            axes[i][i] = 1f;
        }
        var threeAxes = quantizer.train(ord -> axes[ord % 3], 300, dim, ord -> zero);
        assertOrthonormalRows(threeAxes.wT(), nDims, dim, 1e-3f);
        assertThat(capturedEnergy(identityRows(3, dim), 3, threeAxes.wT(), nDims, dim), greaterThan(3 - 1e-3f));

        var oneAxis = quantizer.train(ord -> axes[0], 300, dim, ord -> zero);
        assertOrthonormalRows(oneAxis.wT(), nDims, dim, 1e-3f);
        assertThat(capturedEnergy(identityRows(1, dim), 1, oneAxis.wT(), nDims, dim), greaterThan(1 - 1e-3f));
    }

    public void testWarmStartRotatesTheRefinedBasis() throws IOException {
        // Variance falls geometrically with the coordinate. The multiplications of the warm start keep the subspace but
        // pull the basis toward the leading eigenvectors, which, without a new rotation, leaves the first projected
        // coordinates with hundreds of times the variance of the last. A rotation spreads it
        int dim = 32;
        float[][] vectors = new float[400][dim];
        for (float[] vector : vectors) {
            for (int j = 0; j < dim; j++) {
                vector[j] = (float) (random().nextGaussian() * Math.pow(0.8, j));
            }
        }
        float[] centroid = new float[dim];
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroid;
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        int nDims = quantizer.nDims(dim);
        var cold = quantizer.train(ord -> vectors[ord], vectors.length, dim, centroidGetter);

        var warm = quantizer.trainWarmStart(ord -> vectors[ord], vectors.length, dim, centroidGetter, cold.matrix(), 2);

        assertTrue(warm.learned());
        assertNotEquals(cold.matrix().id(), warm.matrix().id());
        assertOrthonormalRows(warm.wT(), nDims, dim, 1e-3f);
        double coldRatio = coordinateVarianceRatio(cold.wT(), nDims, dim, vectors);
        double warmRatio = coordinateVarianceRatio(warm.wT(), nDims, dim, vectors);
        assertThat("cold-trained variance ratio", coldRatio, lessThan(100.0));
        assertThat("warm-started variance ratio (cold was " + coldRatio + ")", warmRatio, lessThan(100.0));
    }

    public void testRetainedEnergy() {
        int n = randomIntBetween(4, 32);
        int k = randomIntBetween(1, n);
        float[][] vectors = new float[randomIntBetween(k, 100)][];
        float[] secondMoment = new float[n * n];
        for (int v = 0; v < vectors.length; v++) {
            vectors[v] = VectorTestUtils.randomFloatVector(n);
            for (int i = 0; i < n; i++) {
                for (int j = 0; j < n; j++) {
                    secondMoment[i * n + j] += vectors[v][i] * vectors[v][j];
                }
            }
        }
        float[] basisT = VectorTestUtils.plantedSubspace(random(), n, k);
        // sum_j b_j^T C b_j is the sum over the vectors of their squared projections onto the basis
        double expected = 0;
        for (float[] vector : vectors) {
            for (int j = 0; j < k; j++) {
                double projection = ESVectorUtil.dotProduct(basisT, j * n, vector, 0, n);
                expected += projection * projection;
            }
        }
        assertThat(AshUtils.retainedEnergy(secondMoment, basisT, n, k, executor()), closeTo(expected, 1e-3 * expected));
        // refining reports the energy of the basis it starts from, before refining it
        var refined = AshUtils.refineSubspace(secondMoment, n, k, basisT.clone(), randomIntBetween(1, 4), executor());
        assertThat(refined.startingEnergy(), closeTo(expected, 1e-3 * expected));
    }

    /**
     * {@code reuseIfFits} keeps a W learned from the merged vectors' distribution, and replaces one learned before half of
     * them shifted to another distribution with the W training learns from them, which captures the new one better.
     */
    public void testReuseIfFitsKeepsProjectionThatFitsAndReplacesOneThatDoesNot() throws IOException {
        int dim = 32;
        int rank = 4;
        AsymmetricHashingQuantizer quantizer = reuseTestQuantizer();
        int nDims = quantizer.nDims(dim);
        float[] centroid = new float[dim];
        float[] before = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] learnedFrom = VectorTestUtils.plantedVectors(random(), dim, rank, 400, before);
        var candidate = quantizer.train(ord -> learnedFrom[ord], learnedFrom.length, dim, ord -> centroid);
        assertThat(candidate.learned(), is(true));

        for (boolean shifted : new boolean[] { false, true }) {
            float[] after = shifted ? VectorTestUtils.plantedSubspace(random(), dim, rank) : before;
            float[][] merged = new float[400][];
            System.arraycopy(VectorTestUtils.plantedVectors(random(), dim, rank, 200, before), 0, merged, 0, 200);
            System.arraycopy(VectorTestUtils.plantedVectors(random(), dim, rank, 200, after), 0, merged, 200, 200);
            var result = quantizer.reuseIfFits(
                ord -> merged[ord],
                merged.length,
                dim,
                ord -> centroid,
                candidate.matrix(),
                AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
                AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            );
            if (shifted == false) {
                assertThat("reused unchanged", result.matrix(), sameInstance(candidate.matrix()));
            } else {
                var trained = quantizer.train(ord -> merged[ord], merged.length, dim, ord -> centroid);
                assertThat(result.matrix().id(), not(equalTo(candidate.matrix().id())));
                assertThat(result.wT(), equalTo(trained.wT()));
                assertThat(
                    capturedEnergy(after, rank, result.wT(), nDims, dim),
                    greaterThan(capturedEnergy(after, rank, candidate.wT(), nDims, dim))
                );
            }
        }
    }

    /**
     * A good fit needs just the sample. A marginal miss can still pass the full check, whereas a large shift
     * to orthogonal directions must replace W.
     */
    public void testReuseIfFitsSamplesBeforeRefining() throws IOException {
        int dim = 128;
        int nDims = reuseTestQuantizer().nDims(dim);
        int count = dim * 10; // a full training sample for this quantizer
        long fitBytes = AsymmetricHashingQuantizer.sampledEnergyBytes(count, dim, nDims);
        long trainingBytes = AsymmetricHashingQuantizer.trainingBytes(count, dim, nDims, count, 0);
        float[] centroid = new float[dim];
        float[][] axes = new float[dim][dim];
        float[] wT = new float[nDims * dim];
        for (int i = 0; i < dim; i++) {
            axes[i][i] = 1;
            if (i < nDims) {
                wT[i * dim + i] = 1;
            }
        }
        // W keeps the first nDims axes exactly, and none of the others.
        var candidate = AshProjectionMatrix.of(wT, dim, nDims, UUID.randomUUID(), count, 1f);
        // With this quantizer's seed the fit sample includes 54 of the first 60 vectors: just over 5% of the
        // 1024 sampled vectors, while 60 is just under 5% of the full 1280. Only the full check will keep W.
        for (int shifted : new int[] { 0, 60, count / 2 }) {
            // A sample hit needs no refinement memory. On a miss, the two reservations must not overlap.
            CircuitBreaker breaker = segmentBuildBreaker(shifted == 0 ? fitBytes : trainingBytes);
            var quantizer = breakerTestQuantizer(breaker);
            AtomicInteger reads = new AtomicInteger();
            CheckedIntFunction<float[], IOException> vectors = ord -> {
                if (reads.getAndIncrement() == 0) {
                    assertThat(breaker.getUsed(), equalTo(fitBytes));
                }
                return axes[ord % nDims + (ord < shifted ? nDims : 0)];
            };
            var result = quantizer.reuseIfFits(
                vectors,
                count,
                dim,
                ord -> centroid,
                candidate,
                AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
                AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            );
            assertThat(breaker.getUsed(), equalTo(0L));
            assertThat(breaker.getTrippedCount(), equalTo(0L));
            if (shifted == 0) {
                assertThat(reads.get(), equalTo(AsymmetricHashingQuantizer.FIT_CHECK_SAMPLE_SIZE));
            } else {
                assertThat(reads.get(), greaterThan(AsymmetricHashingQuantizer.FIT_CHECK_SAMPLE_SIZE));
            }
            if (shifted == count / 2) {
                assertThat(result.matrix().id(), not(equalTo(candidate.id())));
            } else {
                assertThat(result.matrix(), sameInstance(candidate));
            }
        }
    }

    /**
     * A shift to directions orthogonal to W's subspace leaves the subspace refined from W where it is, so comparing with the
     * refinement alone would reuse W; comparing with what W retained of its own training sample replaces it.
     */
    public void testReuseIfFitsReplacesProjectionOfOrthogonalShift() throws IOException {
        int dim = 32;
        AsymmetricHashingQuantizer quantizer = reuseTestQuantizer();
        int nDims = quantizer.nDims(dim);
        // energy in every direction of W, as with real embeddings; with a few strong directions only, the refinement would
        // leave W's weak ones for the new directions
        float[] before = VectorTestUtils.plantedSubspace(random(), dim, nDims);
        float[] centroid = new float[dim];
        float[][] learnedFrom = VectorTestUtils.plantedVectors(random(), dim, nDims, 400, before);
        // as many new directions, as strong as W's, so that the refinement has no stronger directions to turn to
        int rank = dim - nDims;
        var candidate = quantizer.train(ord -> learnedFrom[ord], learnedFrom.length, dim, ord -> centroid);

        // a basis orthogonal to every row of W: the rows after W's, once W's rows and random ones are orthonormalized together
        float[] rows = new float[dim * dim];
        System.arraycopy(candidate.wT(), 0, rows, 0, nDims * dim);
        System.arraycopy(AshUtils.randomGaussians(random(), rank * dim), 0, rows, nDims * dim, rank * dim);
        AshUtils.orthonormalizeRows(rows, dim, nDims + rank, executor());
        float[] after = Arrays.copyOfRange(rows, nDims * dim, (nDims + rank) * dim);
        float[][] merged = new float[400][];
        System.arraycopy(VectorTestUtils.plantedVectors(random(), dim, nDims, 200, before), 0, merged, 0, 200);
        System.arraycopy(VectorTestUtils.plantedVectors(random(), dim, rank, 200, after), 0, merged, 200, 200);
        CheckedIntFunction<float[], IOException> vectors = ord -> merged[ord];

        var subspaceOnly = quantizer.reuseIfFits(
            vectors,
            merged.length,
            dim,
            ord -> centroid,
            candidate.matrix(),
            AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
            AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
            1
        );
        assertThat("the refinement stays where W is", subspaceOnly.matrix(), sameInstance(candidate.matrix()));
        var result = quantizer.reuseIfFits(
            vectors,
            merged.length,
            dim,
            ord -> centroid,
            candidate.matrix(),
            AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
            AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
            AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
        );
        assertThat(result.matrix().id(), not(equalTo(candidate.matrix().id())));
    }

    /**
     * A learned W records the fraction of its training sample's energy it retains: the mean, over the sample's vectors,
     * centered by cluster and normalized, of the fraction of each that W keeps. The estimate a segment checks a shared W
     * with gives the same value on the same vectors.
     */
    public void testLearnedProjectionRecordsRetainedEnergy() throws IOException {
        int dim = 32;
        int rank = randomIntBetween(2, 8);
        AsymmetricHashingQuantizer quantizer = reuseTestQuantizer();
        int nDims = quantizer.nDims(dim);
        float[] centroid = new float[dim];
        // no more than a training sample, so that all of them are in it
        float[][] vectors = VectorTestUtils.plantedVectors(
            random(),
            dim,
            rank,
            randomIntBetween(2 * nDims, 10 * dim),
            VectorTestUtils.plantedSubspace(random(), dim, rank)
        );
        var trained = quantizer.train(ord -> vectors[ord], vectors.length, dim, ord -> centroid);
        assertThat(trained.learned(), is(true));

        double expected = 0;
        for (float[] vector : vectors) {
            float[] normalized = vector.clone();
            ESVectorUtil.l2Normalize(normalized);
            for (int j = 0; j < nDims; j++) {
                double projection = ESVectorUtil.dotProduct(trained.wT(), j * dim, normalized, 0, dim);
                expected += projection * projection;
            }
        }
        expected /= vectors.length;
        assertThat((double) trained.matrix().retainedEnergy(), closeTo(expected, 1e-3));
        assertThat(
            quantizer.sampledRetainedEnergy(ord -> vectors[ord], vectors.length, ord -> centroid, dim, trained.w(), nDims),
            closeTo(expected, 1e-3)
        );
    }

    /**
     * {@code useSharedIfFits} uses the shared W for vectors of its distribution, learns a W as training does for another
     * distribution, and uses the seeded projection for a segment too small to learn W from.
     */
    public void testUseSharedIfFits() throws IOException {
        int dim = 32;
        int rank = 4;
        AsymmetricHashingQuantizer quantizer = reuseTestQuantizer();
        int minLearned = 2 * quantizer.nDims(dim);
        float[] centroid = new float[dim];
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] learnedFrom = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        var shared = quantizer.train(ord -> learnedFrom[ord], learnedFrom.length, dim, ord -> centroid);
        assertThat(shared.learned(), is(true));

        for (int flush = 0; flush < 3; flush++) {
            boolean shifted = flush == 1;
            boolean tiny = flush == 2;
            float[][] flushed = VectorTestUtils.plantedVectors(
                random(),
                dim,
                rank,
                tiny ? randomIntBetween(1, minLearned - 1) : randomIntBetween(minLearned, 400),
                shifted ? VectorTestUtils.plantedSubspace(random(), dim, rank) : planted
            );
            var result = quantizer.useSharedIfFits(
                ord -> flushed[ord],
                flushed.length,
                dim,
                ord -> centroid,
                shared.matrix(),
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            );
            if (tiny) {
                assertThat(result.matrix().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
            } else if (shifted) {
                var trained = quantizer.train(ord -> flushed[ord], flushed.length, dim, ord -> centroid);
                assertThat(result.wT(), equalTo(trained.wT()));
            } else {
                assertThat(result.matrix(), sameInstance(shared.matrix()));
            }
        }
    }

    /** Projects to half the dimensions, learning W without Procrustes iterations from samples of 10 x dims vectors. */
    private AsymmetricHashingQuantizer reuseTestQuantizer() {
        return new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
    }

    public void testWarmStartWithoutVarianceReturnsTheInheritedMatrix() throws IOException {
        // every merged vector is its own centroid: there is no second moment to refine the inherited matrix with
        int dim = 32;
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, 4);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, 4, 100, planted);
        float[] zero = new float[dim];
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        // an inherited sample size other than the merged sample's, so that recording the merged one instead would show
        int inheritedSampleSize = vectors.length + 1;
        AshProjectionMatrix inherited = AshProjectionMatrix.of(
            train(quantizer, vectors, i -> zero).wT(),
            dim,
            quantizer.nDims(dim),
            UUID.randomUUID(),
            inheritedSampleSize,
            0f
        );
        float[] inheritedCopy = inherited.wT().clone();

        var warm = quantizer.trainWarmStart(ord -> zero, vectors.length, dim, ord -> zero, inherited, 2);

        assertArrayEquals(inheritedCopy, warm.wT(), 0f);
        assertTrue(warm.learned());
        assertSame("the inherited matrix, unchanged, keeps its id and sample size", inherited, warm.matrix());
        assertEquals(inheritedSampleSize, warm.matrix().trainingSampleSize());
        for (float v : warm.wT()) {
            assertTrue(Float.isFinite(v));
        }
    }

    public void testWarmStartWithTooFewVectorsReturnsTheInheritedMatrix() throws IOException {
        // fewer vectors than twice the projected dimensions cannot refine the inherited matrix, which is returned as-is
        int dim = 32;
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        int nDims = quantizer.nDims(dim);
        int count = randomIntBetween(1, 2 * nDims - 1);
        // an inherited sample size other than the merged count, so that recording the merged one instead would show
        int inheritedSampleSize = 2 * nDims + count;
        AshProjectionMatrix inherited = AshProjectionMatrix.of(
            AshUtils.randomGaussians(random(), nDims * dim),
            dim,
            nDims,
            UUID.randomUUID(),
            inheritedSampleSize,
            0f
        );

        var warm = quantizer.trainWarmStart(ord -> { throw new AssertionError("must not read vectors"); }, count, dim, ord -> {
            throw new AssertionError("must not read centroids");
        }, inherited, 2);

        assertTrue(warm.learned());
        assertSame("the inherited matrix, unchanged, keeps its id and sample size", inherited, warm.matrix());
        assertEquals(inheritedSampleSize, warm.matrix().trainingSampleSize());
    }

    public void testWarmStartWithoutDimensionalityReductionIsRejected() {
        // without dimensionality reduction or Procrustes iterations W is the seeded rotation, which merges never inherit
        int dim = randomIntBetween(4, 64);
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            1.0f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        AshProjectionMatrix inherited = AshProjectionMatrix.of(
            AshUtils.randomOrthogonal(random(), dim, executor()),
            dim,
            dim,
            UUID.randomUUID(),
            0,
            0f
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> quantizer.trainWarmStart(ord -> { throw new AssertionError("must not read vectors"); }, 4 * dim, dim, ord -> {
                throw new AssertionError("must not read centroids");
            }, inherited, 2)
        );
    }

    public void testWarmStartRejectsInheritedMatrixOfAnotherShape() throws IOException {
        int dim = 32;
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, 4, 100, VectorTestUtils.plantedSubspace(random(), dim, 4));
        float[] centroid = new float[dim];
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        // a full rotation, while the quantizer projects to half the dimensions
        AshProjectionMatrix otherShape = AshProjectionMatrix.of(
            AshUtils.randomOrthogonal(random(), dim, executor()),
            dim,
            dim,
            UUID.randomUUID(),
            0,
            0f
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> quantizer.trainWarmStart(ord -> vectors[ord], vectors.length, dim, i -> centroid, otherShape, 2)
        );
    }

    public void testProcrustesIterationsApplyWithoutDimensionalityReduction() throws IOException {
        // With no dimensionality reduction W is just a rotation, which without iterations is random. Configured iterations
        // must still refine it, so with the same seed and data they must change the result
        int dim = 16;
        float[][] vectors = new float[200][];
        for (int i = 0; i < vectors.length; i++) {
            vectors[i] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        float[] zero = new float[dim];
        var randomRotation = train(
            new AsymmetricHashingQuantizer(1.0f, Integer.MAX_VALUE, 2, AsymmetricHashingQuantizer.Method.LEARNED, 0, 10, 42L, executor()),
            vectors,
            i -> zero
        );
        var refined = train(
            new AsymmetricHashingQuantizer(1.0f, Integer.MAX_VALUE, 2, AsymmetricHashingQuantizer.Method.LEARNED, 2, 10, 42L, executor()),
            vectors,
            i -> zero
        );

        assertTrue(refined.learned());
        assertOrthonormalRows(refined.wT(), dim, dim, 1e-3f);
        assertFalse("Procrustes iterations were ignored", Arrays.equals(randomRotation.wT(), refined.wT()));
    }

    public void testSecondMomentOfAMultiBlockSampleMatchesAnIndependentSum() throws IOException {
        // 1280 vectors are one full block of 1024 rows and a partial block of 256. The provider hands out one reused
        // buffer, as the merge path does, so a vector must be copied out before the next is requested, and the vectors
        // have different centroids
        int dim = 128;
        int count = 1280;
        float[][] source = new float[count][];
        for (int i = 0; i < count; i++) {
            source[i] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        float[][] centroids = new float[3][];
        for (int c = 0; c < centroids.length; c++) {
            centroids[c] = VectorTestUtils.randomFloatVector(random(), dim);
        }
        float[] sharedBuffer = new float[dim];
        CheckedIntFunction<float[], IOException> sharedBufferVectors = ord -> {
            System.arraycopy(source[ord], 0, sharedBuffer, 0, dim);
            return sharedBuffer;
        };
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );

        // as many vectors as the sample needs, so all of them are used
        float[] actual = quantizer.buildSecondMoment(sharedBufferVectors, count, ord -> centroids[ord % 3], dim, count);

        double[] expected = new double[dim * dim];
        for (int i = 0; i < count; i++) {
            double[] residual = new double[dim];
            double normSq = 0;
            for (int j = 0; j < dim; j++) {
                residual[j] = (double) source[i][j] - centroids[i % 3][j];
                normSq += residual[j] * residual[j];
            }
            for (int a = 0; a < dim; a++) {
                for (int b = 0; b < dim; b++) {
                    expected[a * dim + b] += residual[a] * residual[b] / normSq;
                }
            }
        }
        double differenceSq = 0;
        double expectedSq = 0;
        for (int i = 0; i < expected.length; i++) {
            double difference = actual[i] - expected[i];
            differenceSq += difference * difference;
            expectedSq += expected[i] * expected[i];
        }
        assertThat("relative error of the second-moment matrix", Math.sqrt(differenceSq / expectedSq), lessThan(1e-4));
    }

    public void testTrainWithoutAnyVarianceFallsBackToRandom() throws IOException {
        // every vector is its own centroid, so every residual is zero
        int dim = 32;
        float[][] vectors = new float[100][dim];
        float[] centroid = new float[dim];
        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        var trained = train(quantizer, vectors, i -> centroid);

        assertFalse(trained.learned());
        assertThat(trained.matrix().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        assertOrthonormalRows(trained.wT(), quantizer.nDims(dim), dim, 1e-4f);
        for (float v : trained.wT()) {
            assertTrue(Float.isFinite(v));
        }
    }

    public void testScoreReconstructsDotProduct() throws IOException {
        int dim = 128;
        int nVectors = 1000;
        int nQueries = 100;
        int nClusters = 4;
        int bitsPerDim = 2;
        float projectedDimsFraction = 0.5f;
        long seed = 42L;
        // Thresholds chosen so a correct implementation passes comfortably but a
        // broken one (missing offset, wrong sign, double-subtracted cross-term) fails.
        double pearsonThreshold = 0.6;
        double recallThreshold = 0.2;
        int k = 10;

        // Use non-unit vectors with meaningful magnitude to stress the offset formula.
        // Unit vectors make centroids near-zero which can mask offset bugs.
        float[][] vectors = new float[nVectors][];
        for (int i = 0; i < nVectors; i++) {
            vectors[i] = AshUtils.randomGaussians(random(), dim);
        }
        float[][] queries = new float[nQueries][];
        for (int i = 0; i < nQueries; i++) {
            queries[i] = AshUtils.randomGaussians(random(), dim);
        }

        // Non-trivial centroids with significant magnitude (shifted clusters)
        int[] assignments = new int[nVectors];
        float[][] centroids = new float[nClusters][dim];
        int[] counts = new int[nClusters];
        for (int i = 0; i < nVectors; i++) {
            assignments[i] = random().nextInt(nClusters);
            counts[assignments[i]]++;
            for (int d = 0; d < dim; d++) {
                centroids[assignments[i]][d] += vectors[i][d];
            }
        }
        for (int c = 0; c < nClusters; c++) {
            for (int d = 0; d < dim; d++) {
                centroids[c][d] /= Math.max(counts[c], 1);
            }
        }
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroids[assignments[i]];

        // Train
        AsymmetricHashingQuantizer ash = new AsymmetricHashingQuantizer(
            projectedDimsFraction,
            Integer.MAX_VALUE,
            bitsPerDim,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            seed,
            executor()
        );
        var w = train(ash, vectors, centroidGetter);
        int nDims = ash.nDims(dim);

        // Precompute per-cluster values
        // Pre-transform each query: qt = wT @ q
        float[][] qt = new float[nQueries][];
        for (int q = 0; q < nQueries; q++) {
            qt[q] = ESVectorUtil.matrixVectorMultiply(w.wT(), nDims, dim, queries[q]);
        }

        // Score matrices: approx[q][i] = ASH-approximated dot(q, v_i), exact[q][i] = true dot
        double[][] exact = new double[nQueries][nVectors];
        double[][] approx = new double[nQueries][nVectors];
        AsymmetricHashingQuantizer.VectorAndNorm[] precomputedPerCluster = new AsymmetricHashingQuantizer.VectorAndNorm[nClusters];
        for (int c = 0; c < nClusters; c++) {
            precomputedPerCluster[c] = AsymmetricHashingQuantizer.precomputeCentroid(centroids[c], w.wT());
        }

        // Group the vectors by cluster, so that a block of encodes shares a single centroid the way a
        // posting list does, then encode cluster by cluster through the production block path.
        int[][] clusterOrds = new int[nClusters][];
        for (int c = 0; c < nClusters; c++) {
            clusterOrds[c] = new int[counts[c]];
        }
        int[] filled = new int[nClusters];
        for (int i = 0; i < nVectors; i++) {
            clusterOrds[assignments[i]][filled[assignments[i]]++] = i;
        }

        int maxBlockSize = 32;
        try (AsymmetricHashingQuantizer.BlockEncoder encoder = ash.newBlockEncoder(w.w(), dim, maxBlockSize)) {
            for (int c = 0; c < nClusters; c++) {
                int[] cluster = clusterOrds[c];
                for (int start = 0; start < cluster.length; start += maxBlockSize) {
                    int blockSize = Math.min(maxBlockSize, cluster.length - start);
                    encoder.reset();
                    for (int j = 0; j < blockSize; j++) {
                        encoder.add(vectors[cluster[start + j]], centroids[c]);
                    }
                    encoder.encode(precomputedPerCluster[c]);

                    for (int j = 0; j < blockSize; j++) {
                        int i = cluster[start + j];

                        for (int q = 0; q < nQueries; q++) {
                            double exactDot = ESVectorUtil.dotProduct(queries[q], vectors[i]);
                            double qDotC = ESVectorUtil.dotProduct(queries[q], centroids[c]);

                            float approxScore = referenceScore(
                                qt[q],
                                (float) qDotC,
                                encoder.code(j),
                                nDims,
                                encoder.scale(j),
                                encoder.offset(j)
                            );

                            exact[q][i] = exactDot;
                            approx[q][i] = approxScore;
                        }
                    }
                }
            }
        }

        // Pearson correlation across all (query, vector) pairs
        double sumE = 0, sumA = 0, sumEE = 0, sumAA = 0, sumEA = 0;
        long n = 0;
        for (int q = 0; q < nQueries; q++) {
            for (int i = 0; i < nVectors; i++) {
                double e = exact[q][i], a = approx[q][i];
                sumE += e;
                sumA += a;
                sumEE += e * e;
                sumAA += a * a;
                sumEA += e * a;
                n++;
            }
        }
        double meanE = sumE / n, meanA = sumA / n;
        double varE = sumEE / n - meanE * meanE;
        double varA = sumAA / n - meanA * meanA;
        double covEA = sumEA / n - meanE * meanA;
        double pearson = covEA / Math.sqrt(varE * varA);
        double recall = recallAtK(approx, exact, k);

        assertThat(pearson, greaterThan(pearsonThreshold));
        assertThat("recall@" + k, recall, greaterThan(recallThreshold));
    }

    /**
     * Covers the block encoder over both a full and a partial block: every gathered vector must come
     * back with a code of the right width holding valid levels, and with the uncentered
     * {@code ⟨x, μ⟩} that the EUCLIDEAN corrections are written from.
     */
    public void testBlockEncoderCoversFullAndPartialBlocks() throws IOException {
        int nVectors = 100;
        int dim = 32;
        float projectedDimsFraction = 0.25f;
        int bitsPerDim = 2;
        int nDims = (int) (dim * projectedDimsFraction);
        // deliberately does not divide nVectors, so the last block of the run is a partial one
        int maxBlockSize = 7;

        float[][] vectors = new float[nVectors][];
        for (int i = 0; i < nVectors; i++) {
            vectors[i] = AshUtils.randomGaussians(random(), dim);
        }
        float[] centroid = AshUtils.randomGaussians(random(), dim);
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroid;

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            projectedDimsFraction,
            Integer.MAX_VALUE,
            bitsPerDim,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor()
        );
        var w = train(quantizer, vectors, centroidGetter);
        AsymmetricHashingQuantizer.VectorAndNorm precomputed = AsymmetricHashingQuantizer.precomputeCentroid(centroid, w.wT());

        try (AsymmetricHashingQuantizer.BlockEncoder encoder = quantizer.newBlockEncoder(w.w(), dim, maxBlockSize)) {
            Float[] validLevels = new Float[] { -1.5f, -0.5f, 0.5f, 1.5f };

            for (int start = 0; start < nVectors; start += maxBlockSize) {
                int blockSize = Math.min(maxBlockSize, nVectors - start);
                encoder.reset();
                assertThat(encoder.size(), equalTo(0));
                for (int j = 0; j < blockSize; j++) {
                    encoder.add(vectors[start + j], centroid);
                }
                encoder.encode(precomputed);

                assertThat(encoder.size(), equalTo(blockSize));
                for (int j = 0; j < blockSize; j++) {
                    float[] code = encoder.code(j);
                    assertThat(code.length, equalTo(nDims));
                    for (float level : code) {
                        assertThat(level, oneOf(validLevels));
                    }
                    assertThat(encoder.scale(j), greaterThan(0f));
                    assertTrue(Float.isFinite(encoder.offset(j)));
                    // the dot product is taken before centering, so it must match the original vector
                    assertThat(encoder.vecCentroidDot(j), equalTo(ESVectorUtil.dotProduct(vectors[start + j], centroid)));
                }
            }
        }
    }

    /**
     * The gain family runs from the projection gain through the stored norm to the unbiased gain, and the gain in use lies
     * between the stored norm and the unbiased gain where the cosine exceeds {@code λ / (1 - λ)}.
     */
    public void testGainFamily() {
        double cosine = randomDoubleBetween(0.1, 1, false);
        assertThat(AsymmetricHashingQuantizer.gain(cosine, 1), closeTo(cosine, 1e-12));
        assertThat(AsymmetricHashingQuantizer.gain(cosine, cosine / (1 + cosine)), closeTo(1, 1e-12));
        assertThat(AsymmetricHashingQuantizer.gain(cosine, 0), closeTo(1 / cosine, 1e-12));

        double weight = AsymmetricHashingQuantizer.GAIN_WEIGHT;
        double above = randomDoubleBetween(weight / (1 - weight) + 1e-3, 1 - 1e-3, true);
        assertThat(AsymmetricHashingQuantizer.gain(above, weight), greaterThan(1.0));
        assertThat(AsymmetricHashingQuantizer.gain(above, weight), lessThan(1 / above));
    }

    /** The scale applies the gain to the cosine between the projected vector and its code. */
    public void testScaleAppliesTheGain() throws IOException {
        int dim = randomIntBetween(64, 256);
        int bitsPerDim = randomFrom(AshCodeLayout.supportedBits());
        int nVectors = 50;

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            randomFrom(0.5f, 1.0f),
            Integer.MAX_VALUE,
            bitsPerDim,
            AsymmetricHashingQuantizer.Method.RANDOM,
            0,
            1,
            42L,
            executor()
        );
        var w = train(quantizer, new float[][] { new float[dim] }, i -> new float[dim]);
        int nDims = quantizer.nDims(dim);
        float[] centroid = VectorTestUtils.randomFloatVector(random(), dim);
        var precomputed = AsymmetricHashingQuantizer.precomputeCentroid(centroid, w.wT());

        float[][] vectors = new float[nVectors][];
        // production uses the int8 encoder, whose projection is approximate, hence its looser tolerance
        boolean int8 = randomBoolean();
        try (var encoder = quantizer.newBlockEncoder(w.w(), dim, nVectors, int8)) {
            for (int i = 0; i < nVectors; i++) {
                vectors[i] = VectorTestUtils.randomFloatVector(random(), dim);
                encoder.add(vectors[i], centroid);
            }
            encoder.encode(precomputed);

            for (int i = 0; i < nVectors; i++) {
                float[] centered = new float[dim];
                ESVectorUtil.subtract(vectors[i], centroid, centered);
                float[] latent = ESVectorUtil.matrixVectorMultiply(w.wT(), nDims, dim, centered);
                float[] code = encoder.code(i);
                double latentNorm = Math.sqrt(ESVectorUtil.dotProduct(latent, latent));
                double codeNorm = Math.sqrt(ESVectorUtil.dotProduct(code, code));
                double codeDotLatent = ESVectorUtil.dotProduct(code, latent);
                double cosine = codeDotLatent / (latentNorm * codeNorm);
                // the reconstruction's component along the projected vector, relative to the vector's norm, is γ C
                double centeredNorm = Math.sqrt(ESVectorUtil.squareDistance(vectors[i], centroid));
                double along = encoder.scale(i) * codeDotLatent / latentNorm / centeredNorm;
                double expected = AsymmetricHashingQuantizer.gain(cosine, AsymmetricHashingQuantizer.GAIN_WEIGHT) * cosine;
                assertThat(along, closeTo(expected, int8 ? 3e-3 : 1e-5));
            }
        }
    }

    public void testInt8BlockEncoderMatchesFloatBlockEncoder() throws IOException {
        int dim = randomIntBetween(128, 512);
        int bitsPerDim = randomFrom(AshCodeLayout.supportedBits());
        int nVectors = 100;
        // does not divide nVectors, so the last block is a partial one
        int maxBlockSize = 32;

        AsymmetricHashingQuantizer quantizer = new AsymmetricHashingQuantizer(
            randomFrom(0.5f, 1.0f),
            Integer.MAX_VALUE,
            bitsPerDim,
            AsymmetricHashingQuantizer.Method.RANDOM,
            0,
            1,
            42L,
            executor()
        );
        var w = train(quantizer, new float[][] { new float[dim] }, i -> new float[dim]);
        float[] centroid = AshUtils.randomGaussians(random(), dim);
        var precomputed = AsymmetricHashingQuantizer.precomputeCentroid(centroid, w.wT());

        double cosineSum = 0;
        var floatEncoder = quantizer.newBlockEncoder(w.w(), dim, maxBlockSize, false);
        var int8Encoder = quantizer.newBlockEncoder(w.w(), dim, maxBlockSize, true);
        for (int start = 0; start < nVectors; start += maxBlockSize) {
            int blockSize = Math.min(maxBlockSize, nVectors - start);
            floatEncoder.reset();
            int8Encoder.reset();
            for (int j = 0; j < blockSize; j++) {
                float[] vector = AshUtils.randomGaussians(random(), dim);
                floatEncoder.add(vector, centroid);
                int8Encoder.add(vector, centroid);
            }
            floatEncoder.encode(precomputed);
            int8Encoder.encode(precomputed);

            for (int j = 0; j < blockSize; j++) {
                float[] floatCode = floatEncoder.code(j);
                float[] int8Code = int8Encoder.code(j);
                double cosine = ESVectorUtil.dotProduct(floatCode, int8Code) / Math.sqrt(
                    (double) ESVectorUtil.dotProduct(floatCode, floatCode) * ESVectorUtil.dotProduct(int8Code, int8Code)
                );
                cosineSum += cosine;
                assertThat(int8Encoder.vecCentroidDot(j), equalTo(floatEncoder.vecCentroidDot(j)));
                assertThat(int8Encoder.scale(j), greaterThan(0f));
                assertTrue(Float.isFinite(int8Encoder.offset(j)));
            }
        }
        // a single vector can differ by a few levels, so the check is on the mean
        assertThat(cosineSum / nVectors, greaterThan(0.98));
    }

    /**
     * How much of the {@code rank} orthonormal vectors in {@code planted} lies in the span of the
     * {@code nDims} orthonormal rows of {@code basisT}: {@code rank} when the span contains them all.
     */
    private static float capturedEnergy(float[] planted, int rank, float[] basisT, int nDims, int dim) {
        float captured = 0;
        for (int u = 0; u < rank; u++) {
            float[] vector = Arrays.copyOfRange(planted, u * dim, (u + 1) * dim);
            float[] coordinates = ESVectorUtil.matrixVectorMultiply(basisT, nDims, dim, vector);
            captured += ESVectorUtil.dotProduct(coordinates, coordinates);
        }
        return captured;
    }

    private static void assertOrthonormalRows(float[] rows, int count, int length, float tolerance) {
        for (int i = 0; i < count; i++) {
            for (int j = 0; j < count; j++) {
                float dot = ESVectorUtil.dotProduct(rows, i * length, rows, j * length, length);
                assertEquals("rows " + i + " and " + j, i == j ? 1f : 0f, dot, tolerance);
            }
        }
    }

    /** The first {@code count} axes as rows of length {@code dim}. */
    private static float[] identityRows(int count, int dim) {
        float[] rows = new float[count * dim];
        for (int i = 0; i < count; i++) {
            rows[i * dim + i] = 1f;
        }
        return rows;
    }

    /**
     * The ratio between the largest and smallest variance over the coordinates of the projection {@code wT} of the vectors
     * once normalized to unit length (zero centroid): how unevenly the variance is spread over the projected coordinates.
     */
    private static double coordinateVarianceRatio(float[] wT, int nDims, int dim, float[][] vectors) {
        double[] variance = new double[nDims];
        for (float[] vector : vectors) {
            float[] normalized = vector.clone();
            ESVectorUtil.l2Normalize(normalized, 0, dim);
            float[] projected = ESVectorUtil.matrixVectorMultiply(wT, nDims, dim, normalized);
            for (int j = 0; j < nDims; j++) {
                variance[j] = Math.fma(projected[j], projected[j], variance[j]);
            }
        }
        double max = Arrays.stream(variance).max().orElseThrow();
        double min = Arrays.stream(variance).min().orElseThrow();
        return max / min;
    }

    private static AsymmetricHashingQuantizer.TrainedProjection train(
        AsymmetricHashingQuantizer quantizer,
        float[][] vectors,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        return quantizer.train(ord -> vectors[ord], vectors.length, vectors[0].length, centroids);
    }

    /** Average overlap@k between approx-top-k and exact-top-k, per query. */
    private static double recallAtK(double[][] approx, double[][] exact, int k) {
        int nQueries = approx.length;
        long hits = 0;
        for (int q = 0; q < nQueries; q++) {
            int[] approxTop = topKIndices(approx[q], k);
            int[] exactTop = topKIndices(exact[q], k);
            Set<Integer> e = Arrays.stream(exactTop).boxed().collect(Collectors.toSet());
            hits += Arrays.stream(approxTop).filter(e::contains).count();
        }
        return (double) hits / ((long) nQueries * k);
    }

    /** Returns indices of the k largest values in scores, unordered. */
    private static int[] topKIndices(double[] scores, int k) {
        return IntStream.range(0, scores.length)
            .boxed()
            .sorted(Comparator.comparingDouble(i -> scores[i]))
            .limit(k)
            .mapToInt(Integer::intValue)
            .toArray();
    }

    /** The approximate dot product ASH reconstructs from a vector's centered codes, its scale and offset, and q·μ. */
    private static float referenceScore(
        float[] queryTransformed,
        float queryDotCentroid,
        float[] codes,
        int nDims,
        float scale,
        float offset
    ) {
        float dot = ESVectorUtil.dotProduct(queryTransformed, codes, nDims);
        return Math.fma(dot, scale, queryDotCentroid + offset);
    }

    /** A segment build breaker that refuses reservations over {@code limitBytes}. */
    private static final String SEGMENT_BUILD_BREAKER_NAME = "segment_build";

    private static CircuitBreaker segmentBuildBreaker(long limitBytes) {
        Settings settings = Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build();
        // the breaker is defined by the DiskBBQ plugin, so tests register it the way a plugin does
        BreakerSettings breakerSettings = new BreakerSettings(
            SEGMENT_BUILD_BREAKER_NAME,
            limitBytes,
            1.0,
            CircuitBreaker.Type.MEMORY,
            CircuitBreaker.Durability.TRANSIENT
        );
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(breakerSettings),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        ).getBreaker(SEGMENT_BUILD_BREAKER_NAME);
    }

    /** As {@link #reuseTestQuantizer}, with training memory reserved on {@code breaker}. */
    private AsymmetricHashingQuantizer breakerTestQuantizer(CircuitBreaker breaker) {
        return new AsymmetricHashingQuantizer(
            0.5f,
            Integer.MAX_VALUE,
            2,
            AsymmetricHashingQuantizer.Method.LEARNED,
            0,
            10,
            42L,
            executor(),
            breaker
        );
    }

    public void testTrainingEstimateGrowsWithTheSecondMomentMatrix() {
        // at the largest dimension the second-moment matrix and its block product alone are 2 * 4096^2 floats
        int dim = 4096;
        int nDims = 1024;
        long bytes = AsymmetricHashingQuantizer.trainingBytes(1_000_000, dim, nDims, dim * 10, 0);
        assertThat(bytes, greaterThanOrEqualTo(2L * dim * dim * Float.BYTES));
        // each Procrustes iteration needs the projected sample as well
        assertThat(
            AsymmetricHashingQuantizer.trainingBytes(1_000_000, dim, nDims, dim * 10, 1),
            greaterThan(bytes + (long) AsymmetricHashingQuantizer.MAX_PROCRUSTES_SAMPLES * nDims * Float.BYTES)
        );
    }

    public void testTrainingReservesExactlyItsEstimateAndReleasesIt() throws IOException {
        int dim = 32;
        int rank = 4;
        float[] centroid = new float[dim];
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        int nDims = reuseTestQuantizer().nDims(dim);
        long needed = AsymmetricHashingQuantizer.trainingBytes(vectors.length, dim, nDims, Math.min(dim * 10, vectors.length), 0);

        CircuitBreaker enough = segmentBuildBreaker(needed);
        var trained = breakerTestQuantizer(enough).train(ord -> vectors[ord], vectors.length, dim, ord -> centroid);
        assertThat(trained.learned(), is(true));
        assertThat(enough.getUsed(), equalTo(0L));
        assertThat(enough.getTrippedCount(), equalTo(0L));

        CircuitBreaker notEnough = segmentBuildBreaker(needed - 1);
        expectThrows(
            CircuitBreakingException.class,
            () -> breakerTestQuantizer(notEnough).train(ord -> vectors[ord], vectors.length, dim, ord -> centroid)
        );
        assertThat("a refused reservation is not held", notEnough.getUsed(), equalTo(0L));
        assertThat(notEnough.getTrippedCount(), equalTo(1L));
    }

    public void testProjectionsThatNeedNoTrainingDoNotReserve() throws IOException {
        int dim = 32;
        float[] centroid = new float[dim];
        // never more than a byte: anything reserved is refused
        CircuitBreaker breaker = segmentBuildBreaker(1);
        AsymmetricHashingQuantizer quantizer = breakerTestQuantizer(breaker);
        int tooFew = 2 * quantizer.nDims(dim) - 1;
        float[][] vectors = VectorTestUtils.plantedVectors(random(), dim, 4, tooFew, VectorTestUtils.plantedSubspace(random(), dim, 4));

        var seeded = quantizer.train(ord -> vectors[ord], vectors.length, dim, ord -> centroid);
        assertThat(seeded.matrix().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
        assertThat(quantizer.seededProjection(dim, quantizer.nDims(dim)).matrix().id(), equalTo(seeded.matrix().id()));
    }

    public void testReusingAndWarmStartingReserveAndReleaseTheirMemory() throws IOException {
        int dim = 32;
        int rank = 4;
        float[] centroid = new float[dim];
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] learnedFrom = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        var candidate = reuseTestQuantizer().train(ord -> learnedFrom[ord], learnedFrom.length, dim, ord -> centroid);
        assertThat(candidate.learned(), is(true));
        float[][] merged = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);

        CircuitBreaker enough = segmentBuildBreaker(1024L * 1024 * 1024);
        AsymmetricHashingQuantizer unrestricted = breakerTestQuantizer(enough);
        unrestricted.reuseIfFits(
            ord -> merged[ord],
            merged.length,
            dim,
            ord -> centroid,
            candidate.matrix(),
            AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
            AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
            AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
        );
        unrestricted.trainWarmStart(
            ord -> merged[ord],
            merged.length,
            dim,
            ord -> centroid,
            candidate.matrix(),
            AshPostingsListWriter.WARM_START_REFINE_ITERATIONS
        );
        unrestricted.useSharedIfFits(
            ord -> merged[ord],
            merged.length,
            dim,
            ord -> centroid,
            candidate.matrix(),
            AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
        );
        assertThat(enough.getUsed(), equalTo(0L));
        assertThat(enough.getTrippedCount(), equalTo(0L));

        CircuitBreaker refusing = segmentBuildBreaker(1);
        AsymmetricHashingQuantizer restricted = breakerTestQuantizer(refusing);
        expectThrows(
            CircuitBreakingException.class,
            () -> restricted.reuseIfFits(
                ord -> merged[ord],
                merged.length,
                dim,
                ord -> centroid,
                candidate.matrix(),
                AshPostingsListWriter.WARM_START_REFINE_ITERATIONS,
                AshPostingsListWriter.REUSE_ENERGY_TOLERANCE,
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            )
        );
        expectThrows(
            CircuitBreakingException.class,
            () -> restricted.trainWarmStart(
                ord -> merged[ord],
                merged.length,
                dim,
                ord -> centroid,
                candidate.matrix(),
                AshPostingsListWriter.WARM_START_REFINE_ITERATIONS
            )
        );
        expectThrows(
            CircuitBreakingException.class,
            () -> restricted.useSharedIfFits(
                ord -> merged[ord],
                merged.length,
                dim,
                ord -> centroid,
                candidate.matrix(),
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            )
        );
        assertThat(refusing.getUsed(), equalTo(0L));
        assertThat(refusing.getTrippedCount(), equalTo(3L));
    }

    public void testSharedProjectionThatDoesNotFitIsReplacedUnderTheTrainingReservation() throws IOException {
        int dim = 32;
        int rank = 4;
        float[] centroid = new float[dim];
        float[] planted = VectorTestUtils.plantedSubspace(random(), dim, rank);
        float[][] learnedFrom = VectorTestUtils.plantedVectors(random(), dim, rank, 400, planted);
        var shared = reuseTestQuantizer().train(ord -> learnedFrom[ord], learnedFrom.length, dim, ord -> centroid);
        float[][] shifted = VectorTestUtils.plantedVectors(random(), dim, rank, 400, VectorTestUtils.plantedSubspace(random(), dim, rank));

        int nDims = reuseTestQuantizer().nDims(dim);
        long fitCheck = AsymmetricHashingQuantizer.sampledEnergyBytes(shifted.length, dim, nDims);
        long training = AsymmetricHashingQuantizer.trainingBytes(shifted.length, dim, nDims, Math.min(dim * 10, shifted.length), 0);
        assertThat("the fit check is cheaper than training", fitCheck, lessThan(training));

        // room for the fit check but not for learning a replacement: the check's reservation is released before training
        CircuitBreaker breaker = segmentBuildBreaker(training - 1);
        expectThrows(
            CircuitBreakingException.class,
            () -> breakerTestQuantizer(breaker).useSharedIfFits(
                ord -> shifted[ord],
                shifted.length,
                dim,
                ord -> centroid,
                shared.matrix(),
                AshPostingsListWriter.RETAINED_ENERGY_TOLERANCE
            )
        );
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(breaker.getTrippedCount(), equalTo(1L));
    }
}
