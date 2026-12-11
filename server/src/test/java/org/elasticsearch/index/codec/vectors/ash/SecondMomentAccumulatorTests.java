/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/** Learning the shared W from the sum of flushes' second-moment matrices, see {@link SecondMomentAccumulator}. */
public class SecondMomentAccumulatorTests extends ESTestCase {

    private static final int DIM = 32;
    private static final int FULL_SAMPLE = 10 * DIM;
    private static final long SUM_BYTES = (long) DIM * DIM * Float.BYTES;

    /** Projects to half the dimensions, without Procrustes iterations. */
    private static AsymmetricHashingQuantizer quantizer() {
        return new AsymmetricHashingQuantizer(0.5f, Integer.MAX_VALUE, 2, AsymmetricHashingQuantizer.Method.LEARNED, 0, 10, 42L, null);
    }

    /** A flush's vectors, near the subspace {@code planted}, and its single cluster's centroid. */
    private record Flush(float[][] vectors, float[] centroid) {
        static Flush of(float[] planted, int count) {
            int rank = planted.length / DIM;
            float[] centroid = VectorTestUtils.plantedVectors(random(), DIM, rank, 1, planted)[0];
            return new Flush(VectorTestUtils.plantedVectors(random(), DIM, rank, count, planted), centroid);
        }

        AshProjectionMatrix addTo(SecondMomentAccumulator accumulator) throws IOException {
            return accumulator.add(quantizer(), ord -> vectors[ord], vectors.length, ord -> centroid);
        }
    }

    /** A subspace of half the projected dimensions, so that flushes from two of them differ, and together fill W. */
    private static float[] plantedSubspace() {
        return VectorTestUtils.plantedSubspace(random(), DIM, quantizer().nDims(DIM) / 2);
    }

    /**
     * Flushes add to the sum until they cover a full sample, not counting one without variance or one that learns W from a
     * full sample itself; W is then learned once, as from all their vectors at once, and the sum released.
     */
    public void testLearnsOnceFromFlushesCoveringAFullSample() throws IOException {
        float[][] planted = new float[][] { plantedSubspace(), plantedSubspace() };
        List<AshProjectionMatrix> offered = new ArrayList<>();
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(DIM, FULL_SAMPLE, offered::add);
        // not counted, nor allocating the sum: a flush without variance, and one that learns W from a full sample itself
        float[] point = Flush.of(planted[0], 1).centroid();
        assertThat(accumulator.add(quantizer(), ord -> point, FULL_SAMPLE - 1, ord -> point), nullValue());
        assertThat(Flush.of(planted[0], randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE)).addTo(accumulator), nullValue());
        assertThat(accumulator.ramBytesUsed(), lessThan(SUM_BYTES));

        List<Flush> flushes = new ArrayList<>();
        int flushed = 0;
        AshProjectionMatrix learned = null;
        while (learned == null) {
            // alternating between the subspaces, so that a W learned from only some flushes differs
            Flush flush = Flush.of(planted[flushes.size() % 2], randomIntBetween(FULL_SAMPLE / 16, FULL_SAMPLE / 4));
            learned = flush.addTo(accumulator);
            flushes.add(flush);
            flushed += flush.vectors().length;
            assertThat("learned once the flushes cover a full sample", learned != null, is(flushed >= FULL_SAMPLE));
            if (learned == null) {
                assertThat(accumulator.ramBytesUsed(), greaterThanOrEqualTo(SUM_BYTES));
            }
        }
        assertThat(offered, contains(sameInstance(learned)));
        assertThat("the sum is released", accumulator.ramBytesUsed(), lessThan(SUM_BYTES));

        float[][] vectors = flushes.stream().flatMap(f -> Arrays.stream(f.vectors())).toArray(float[][]::new);
        float[][] centroids = flushes.stream().flatMap(f -> Stream.generate(f::centroid).limit(f.vectors().length)).toArray(float[][]::new);
        AsymmetricHashingQuantizer quantizer = quantizer();
        int nDims = quantizer.nDims(DIM);
        float[] secondMoment = quantizer.buildSecondMoment(ord -> vectors[ord], flushed, ord -> centroids[ord], DIM, flushed);
        AshProjectionMatrix expected = quantizer.learnedFromSecondMoment(secondMoment, flushed, DIM).matrix();
        assertThat(learned.trainingSampleSize(), equalTo(flushed));
        assertThat("the same subspace", subspaceOverlap(learned.wT(), expected.wT(), nDims), closeTo(1, 1e-3));
        assertThat((double) learned.retainedEnergy(), closeTo(expected.retainedEnergy(), 1e-4));

        assertThat(Flush.of(planted[0], randomIntBetween(1, FULL_SAMPLE)).addTo(accumulator), sameInstance(learned));
        assertThat(offered, contains(sameInstance(learned)));
    }

    /** A discarded accumulator releases its sum, and never learns W. */
    public void testDiscardReleasesTheSum() throws IOException {
        float[] planted = plantedSubspace();
        List<AshProjectionMatrix> offered = new ArrayList<>();
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(DIM, FULL_SAMPLE, offered::add);
        assertThat(Flush.of(planted, randomIntBetween(1, FULL_SAMPLE - 1)).addTo(accumulator), nullValue());
        accumulator.discard();
        assertThat(accumulator.ramBytesUsed(), lessThan(SUM_BYTES));
        assertThat(Flush.of(planted, FULL_SAMPLE - 1).addTo(accumulator), nullValue());
        assertThat(offered, empty());
    }

    /**
     * Concurrent flushes that together cover a full sample learn one W, which every one that gets a W gets. Any two cover
     * it, so W would be learned by every flush after the first two if it were not learned once.
     */
    public void testConcurrentFlushesLearnOneProjection() {
        float[] planted = plantedSubspace();
        int threads = randomIntBetween(3, 8);
        Flush[] flushes = new Flush[threads];
        for (int i = 0; i < threads; i++) {
            flushes[i] = Flush.of(planted, randomIntBetween(FULL_SAMPLE / 2 + 1, FULL_SAMPLE - 1));
        }
        List<AshProjectionMatrix> offered = new CopyOnWriteArrayList<>();
        SecondMomentAccumulator accumulator = new SecondMomentAccumulator(DIM, FULL_SAMPLE, offered::add);
        AshProjectionMatrix[] results = new AshProjectionMatrix[threads];
        startInParallel(threads, i -> {
            try {
                results[i] = flushes[i].addTo(accumulator);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        assertThat(offered, hasSize(1));
        AshProjectionMatrix learned = offered.get(0);
        assertThat(Arrays.asList(results), hasItem(sameInstance(learned)));
        for (AshProjectionMatrix result : results) {
            assertThat(result, anyOf(nullValue(), sameInstance(learned)));
        }
        assertThat(learned.trainingSampleSize(), greaterThanOrEqualTo(FULL_SAMPLE));
    }

    /**
     * The mean, over the {@code nDims} orthonormal rows of {@code wT}, of the fraction of each that the span of the rows of
     * {@code otherT} retains: 1 when they span the same subspace.
     */
    private static double subspaceOverlap(float[] wT, float[] otherT, int nDims) {
        double overlap = 0;
        for (int i = 0; i < nDims; i++) {
            float[] row = Arrays.copyOfRange(wT, i * DIM, (i + 1) * DIM);
            float[] coordinates = ESVectorUtil.matrixVectorMultiply(otherT, nDims, DIM, row);
            overlap += ESVectorUtil.dotProduct(coordinates, coordinates);
        }
        return overlap / nDims;
    }
}
