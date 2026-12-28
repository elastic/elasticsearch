/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.BreakerSettings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

public class VectorTestUtils {

    private VectorTestUtils() {}

    /** A segment build breaker that refuses reservations over {@code limitBytes}. */
    public static CircuitBreaker segmentBuildBreaker(long limitBytes) {
        Settings settings = Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build();
        // the breaker is defined by the DiskBBQ plugin, so tests register it the way a plugin does
        BreakerSettings breakerSettings = new BreakerSettings(
            "segment_build",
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
        ).getBreaker("segment_build");
    }

    public static float[] randomFloatVector(int dims) {
        return randomFloatVector(ESTestCase.random(), dims);
    }

    public static float[] randomFloatVector(Random random, int dims) {
        float[] vec = new float[dims];
        randomFloatVector(random, vec);
        return vec;
    }

    public static void randomFloatVector(Random random, float[] vec) {
        assert vec.length > 0;
        generateRandomFloatVector(random, vec);
    }

    /**
     * Returns a random orthonormal basis of a subspace of {@code rank} dimensions in {@code dims}, one basis vector per
     * row of the returned row-major {@code (rank x dims)} array. With {@link #plantedVectors}, it gives vectors that
     * concentrate their energy in a few directions, as real embeddings do, which isotropic random vectors do not.
     */
    public static float[] plantedSubspace(Random random, int dims, int rank) {
        assert rank <= dims;
        float[] rows = new float[rank * dims];
        for (int r = 0; r < rank; r++) {
            int row = r * dims;
            for (int i = 0; i < dims; i++) {
                rows[row + i] = (float) random.nextGaussian();
            }
            // Gram-Schmidt against the rows before it, twice, so that the rows stay orthogonal in float
            for (int pass = 0; pass < 2; pass++) {
                for (int previous = 0; previous < r; previous++) {
                    float dot = ESVectorUtil.dotProduct(rows, row, rows, previous * dims, dims);
                    ESVectorUtil.linearCombination(-dot, rows, previous * dims, rows, row, dims);
                }
            }
            ESVectorUtil.l2Normalize(rows, row, dims);
        }
        return rows;
    }

    /**
     * Returns {@code count} vectors close to the subspace spanned by the {@code rank} rows of {@code planted}, see
     * {@link #plantedSubspace}: Gaussian combinations of its basis vectors, with a standard deviation of 3, plus a little
     * isotropic Gaussian noise, with a standard deviation of 0.05.
     */
    public static float[][] plantedVectors(Random random, int dims, int rank, int count, float[] planted) {
        float[][] vectors = new float[count][dims];
        for (float[] vector : vectors) {
            for (int r = 0; r < rank; r++) {
                ESVectorUtil.linearCombination(3f * (float) random.nextGaussian(), planted, r * dims, vector, 0, dims);
            }
            for (int i = 0; i < dims; i++) {
                vector[i] += 0.05f * (float) random.nextGaussian();
            }
        }
        return vectors;
    }

    public static float[] randomNormalizedFloatVector(int dims) {
        return randomNormalizedFloatVector(ESTestCase.random(), dims);
    }

    public static float[] randomNormalizedFloatVector(Random random, int dims) {
        float[] vec = new float[dims];
        randomNormalizedFloatVector(random, vec);
        return vec;
    }

    public static void randomNormalizedFloatVector(Random random, float[] vec) {
        double squareSum = generateRandomFloatVector(random, vec);

        double norm = Math.sqrt(squareSum);
        for (int i = 0; i < vec.length; i++) {
            vec[i] = (float) (vec[i] / norm);
        }
    }

    private static double generateRandomFloatVector(Random random, float[] vec) {
        assert vec.length > 0;
        // we don't want a zero-length vector
        double squareSum;
        do {
            squareSum = 0;
            for (int i = 0; i < vec.length; i++) {
                // from -1 to +1
                vec[i] = random.nextFloat() * 2f - 1f;
                squareSum += vec[i] * vec[i];
            }
        } while (squareSum == 0d);

        return squareSum;
    }

    public static byte[] randomByteVector(int dims) {
        return randomByteVector(ESTestCase.random(), dims);
    }

    public static byte[] randomByteVector(Random random, int dims) {
        assert dims > 0;
        // we don't want a zero-length vector
        byte[] vec = new byte[dims];
        do {
            random.nextBytes(vec);
        } while (Arrays.equals(vec, new byte[dims]));

        return vec;
    }
}
