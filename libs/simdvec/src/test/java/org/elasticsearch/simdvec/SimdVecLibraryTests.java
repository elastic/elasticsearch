/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.logging.NodeNamePatternConverter;
import org.elasticsearch.foreign.testing.GuardPageAllocator;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.lang.foreign.ValueLayout.JAVA_FLOAT_UNALIGNED;

public abstract class SimdVecLibraryTests extends ESTestCase {

    static {
        NodeNamePatternConverter.setGlobalNodeName("foo");
        LogConfigurator.configureESLogging(); // native access requires logging to be initialized
    }

    public static final Class<IllegalArgumentException> IAE = IllegalArgumentException.class;
    public static final Class<IndexOutOfBoundsException> IOOBE = IndexOutOfBoundsException.class;

    protected static SimdVecLibrary vectorSimilarityFunctions;
    protected Arena arena;

    protected final SimdVecLibrary.SimilarityFunction function;
    protected final int size;

    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        var dims1 = Arrays.stream(new int[] { 1, 2, 4, 6, 8, 12, 13, 16, 25, 31, 32, 33, 64, 100, 128, 207, 256, 300, 512, 702, 768 });
        var dims2 = Arrays.stream(new int[] { 1000, 1023, 1024, 1025, 2047, 2048, 2049, 4095, 4096, 4097 });
        return () -> IntStream.concat(dims1, dims2)
            .boxed()
            .flatMap(i -> Stream.of(SimdVecLibrary.SimilarityFunction.values()).map(f -> new Object[] { f, i }))
            .iterator();
    }

    protected SimdVecLibraryTests(SimdVecLibrary.SimilarityFunction function, int size) {
        this.function = function;
        this.size = size;

        logger.info(platformMsg());
    }

    public static void setup() {
        var simdVecSupported = supported();
        if (simdVecSupported) {
            vectorSimilarityFunctions = SimdVecLibrary.instance().orElse(null);
            assertNotNull("native vector library must be available on [" + platformMsg() + "]", vectorSimilarityFunctions);
        }
        assumeTrue(notSupportedMsg(), simdVecSupported);
    }

    @Before
    public void createArena() {
        // Occasionally back the segments of a test with a guard page, so that a native over-read faults
        // instead of silently returning a wrong score.
        // The arena is per test, not per suite: guard pages keep mappings alive until the arena is closed,
        // and repeating the tests many times in one suite run would otherwise exhaust the mapping limit.
        var useGuardPageAllocator = randomBoolean();
        arena = GuardPageAllocator.isSupported() && useGuardPageAllocator ? GuardPageAllocator.ofConfined() : Arena.ofConfined();
    }

    @After
    public void closeArena() {
        arena.close();
    }

    protected SimdVecLibrary getVectorDistance() {
        return vectorSimilarityFunctions;
    }

    public static boolean supported() {
        return SimdVecLibrary.isNativeVectorLibSupported() && VecCaps.caps() > 0;
    }

    public static String notSupportedMsg() {
        return "Not supported on [" + platformMsg() + "]";
    }

    public static String platformMsg() {
        var jdkVersion = Runtime.version().feature();
        var arch = System.getProperty("os.arch");
        var osName = System.getProperty("os.name");
        return "JDK=" + jdkVersion + ", os=" + osName + ", arch=" + arch;
    }

    protected static RuntimeException rethrow(Throwable t) {
        if (t instanceof Error err) {
            throw err;
        }
        return t instanceof RuntimeException re ? re : new RuntimeException(t);
    }

    public static float[] randomFloatArray(int length) {
        float[] fa = new float[length];
        for (int i = 0; i < length; i++) {
            fa[i] = randomFloat();
        }
        return fa;
    }

    /** The masked kernels leave the slots of unselected vectors untouched; no similarity under test produces this value. */
    protected static final float UNSELECTED_SCORE = Float.NaN;

    /** A random mask over a block of {@code count} vectors: none, all, a single one, or a random selection. */
    protected static int randomBulkMask(int count) {
        return switch (randomInt(3)) {
            case 0 -> 0;
            case 1 -> BulkMask.all(count);
            case 2 -> BulkMask.select(0, randomInt(count - 1));
            case 3 -> randomInt() & BulkMask.all(count);
            default -> throw new AssertionError();
        };
    }

    /**
     * A random mask over a block of {@code count} vectors, {@code count < 32}, that also selects vectors past the end of the block.
     * The public masked bindings assert on such masks, so tests pass them to the {@code _raw} bindings to check that the native
     * kernels still never read vectors or write scores past the block.
     */
    protected static int randomInvalidBulkMask(int count) {
        int validMask = count == 0 ? 0 : randomBulkMask(count);
        int pastTheBlock = BulkMask.select(randomInt() & ~BulkMask.all(count), randomIntBetween(count, Integer.SIZE - 1));
        return validMask | pastTheBlock;
    }

    /** A float array of {@code count} scores, all {@link #UNSELECTED_SCORE}. */
    protected static float[] unselectedScores(int count) {
        float[] scores = new float[count];
        Arrays.fill(scores, UNSELECTED_SCORE);
        return scores;
    }

    /** A native segment of {@code count} scores, all {@link #UNSELECTED_SCORE}. */
    protected MemorySegment unselectedScoresSegment(int count) {
        MemorySegment scores = arena.allocate((long) count * Float.BYTES, Float.BYTES);
        MemorySegment.copy(unselectedScores(count), 0, scores, JAVA_FLOAT_UNALIGNED, 0L, count);
        return scores;
    }

    protected static void assertScoresEquals(float[] expectedScores, MemorySegment expectedScoresSeg) {
        assertScoresEquals(expectedScores, expectedScoresSeg, 0f);
    }

    protected static void assertScoresEquals(float[] expectedScores, MemorySegment expectedScoresSeg, float delta) {
        assert expectedScores.length == (expectedScoresSeg.byteSize() / Float.BYTES);
        for (int i = 0; i < expectedScores.length; i++) {
            assertEquals(
                "Difference at offset " + i,
                expectedScores[i],
                expectedScoresSeg.get(JAVA_FLOAT_UNALIGNED, (long) i * Float.BYTES),
                delta
            );
        }
    }

    /**
     * Asserts that {@code call} rejects a heap segment, as every binding without {@code @Critical} does.
     * The generated binding checks this with an {@code assert}, so the failure is an {@link AssertionError}.
     */
    protected static void assertRejectsHeapSegments(ThrowingRunnable call) {
        AssertionError e = expectThrows(AssertionError.class, call);
        assertEquals("non-critical bindings require native memory segments", e.getMessage());
    }
}
