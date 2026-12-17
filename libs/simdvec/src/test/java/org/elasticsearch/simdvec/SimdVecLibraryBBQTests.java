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

import org.elasticsearch.common.util.CollectionUtils;
import org.junit.BeforeClass;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;

public class SimdVecLibraryBBQTests extends SimdVecLibraryTests {

    private final SimdVecLibrary.BBQType type;

    private final byte maxQueryValue;
    private final byte maxIndexValue;

    public SimdVecLibraryBBQTests(SimdVecLibrary.BBQType type, SimdVecLibrary.SimilarityFunction function, int size) {
        super(function, size);
        this.type = type;
        this.maxQueryValue = (byte) ((1 << type.queryBits()) - 1);
        this.maxIndexValue = (byte) ((1 << type.dataBits()) - 1);
    }

    @ParametersFactory
    public static Iterable<Object[]> parametersFactory() {
        List<Object[]> baseParams = CollectionUtils.iterableAsArrayList(SimdVecLibraryTests.parametersFactory());
        // BBQ only with dimensions a multiple of 8
        baseParams.removeIf(os -> (Integer) os[1] % 8 != 0);
        // cosine is not a thing on BBQ
        baseParams.removeIf(os -> os[0] == SimdVecLibrary.SimilarityFunction.COSINE);
        // remove all square distance (not implemented yet)
        baseParams.removeIf(os -> os[0] == SimdVecLibrary.SimilarityFunction.SQUARE_DISTANCE);

        return () -> Stream.of(SimdVecLibrary.BBQType.values())
            .flatMap(bbq -> baseParams.stream().map(os -> CollectionUtils.concatLists(List.of(bbq), Arrays.asList(os))))
            .map(List::toArray)
            .iterator();
    }

    @BeforeClass
    public static void beforeClass() {
        SimdVecLibraryTests.setup();
    }

    public void testInt4BinaryVectors() {
        assumeTrue(notSupportedMsg(), supported());
        final int dims = size;
        final int numVecs = randomIntBetween(2, 101);

        final int indexVectorBytes = BBQTestUtils.numBytes(dims, type.dataBits());
        final int queryVectorBytes = queryBytes(dims);

        var unpackedIndexVectors = new byte[numVecs][dims];
        var unpackedQueryVectors = new byte[numVecs][dims];

        var indexVectors = new byte[numVecs][];
        var queryVectors = new byte[numVecs][];

        var indexSegment = arena.allocate((long) indexVectorBytes * numVecs);
        var querySegment = arena.allocate((long) queryVectorBytes * numVecs);

        for (int i = 0; i < numVecs; i++) {

            randomBytesBetween(unpackedIndexVectors[i], (byte) 0, maxIndexValue);
            randomBytesBetween(unpackedQueryVectors[i], (byte) 0, maxQueryValue);

            indexVectors[i] = packDoc(unpackedIndexVectors[i]);
            queryVectors[i] = packQuery(unpackedQueryVectors[i]);

            MemorySegment.copy(indexVectors[i], 0, indexSegment, ValueLayout.JAVA_BYTE, (long) i * indexVectorBytes, indexVectorBytes);
            MemorySegment.copy(queryVectors[i], 0, querySegment, ValueLayout.JAVA_BYTE, (long) i * queryVectorBytes, queryVectorBytes);
        }

        final int loopTimes = 1000;
        for (int i = 0; i < loopTimes; i++) {
            int queryIndex = randomInt(numVecs - 1);
            int indexIndex = randomInt(numVecs - 1);
            var querySlice = querySegment.asSlice((long) queryIndex * queryVectorBytes, queryVectorBytes);
            var indexSlice = indexSegment.asSlice((long) indexIndex * indexVectorBytes, indexVectorBytes);

            float expected = ScalarOperations.similarity(function, unpackedQueryVectors[queryIndex], unpackedIndexVectors[indexIndex]);
            assertEquals(expected, nativeSimilarity(indexSlice, querySlice, indexVectorBytes), 0f);

            var queryHeapSegment = MemorySegment.ofArray(queryVectors[queryIndex]);
            assertRejectsHeapSegments(() -> nativeSimilarity(indexSlice, queryHeapSegment, indexVectorBytes));

            // trivial bulk with a single vector
            float[] bulkScore = new float[1];
            nativeSimilarityBulk(indexSlice, querySlice, indexVectorBytes, 1, MemorySegment.ofArray(bulkScore));
            assertEquals(expected, bulkScore[0], 0f);
        }
    }

    public void testMaxDotProduct() {
        assumeTrue(notSupportedMsg(), supported());
        // Set every bit plane to one to exercise the maximum per-byte sum before the SIMD reduction.
        var doc = new byte[size];
        var query = new byte[size];
        Arrays.fill(doc, maxIndexValue);
        Arrays.fill(query, maxQueryValue);
        int docBytes = BBQTestUtils.numBytes(size, type.dataBits());
        var docSegment = arena.allocate(docBytes).copyFrom(MemorySegment.ofArray(packDoc(doc)));
        var querySegment = arena.allocate(queryBytes(size)).copyFrom(MemorySegment.ofArray(packQuery(query)));
        long expected = (long) size * maxIndexValue * maxQueryValue;
        assertEquals(expected, nativeSimilarity(docSegment, querySegment, docBytes));
    }

    private record TestData(
        byte[] unpackedQueryVector,
        byte[] queryVector,
        MemorySegment querySegment,
        int queryVectorBytes,
        byte[][] unpackedIndexVectors,
        MemorySegment indexSegment,
        int indexVectorBytes
    ) {}

    TestData createTestData(final int numVecs, final int dims, final SimdVecLibrary.BBQType type, final long extraData) {
        final byte maxIndexValue = (byte) ((1 << type.dataBits()) - 1);
        final byte maxQueryValue = (byte) ((1 << type.queryBits()) - 1);

        final int indexVectorBytes = BBQTestUtils.numBytes(dims, type.dataBits());
        final int queryVectorBytes = queryBytes(type, dims);

        var unpackedIndexVectors = new byte[numVecs][dims];
        var unpackedQueryVector = new byte[dims];

        var indexVectors = new byte[numVecs][];

        // Mimics extra data at the end
        var indexLineLength = indexVectorBytes + extraData;

        var indexSegment = arena.allocate(indexLineLength * numVecs);
        var querySegment = arena.allocate(queryVectorBytes);

        randomBytesBetween(unpackedQueryVector, (byte) 0, maxQueryValue);
        var queryVector = packQuery(type, unpackedQueryVector);
        MemorySegment.copy(queryVector, 0, querySegment, ValueLayout.JAVA_BYTE, 0L, queryVectorBytes);

        for (int i = 0; i < numVecs; i++) {
            randomBytesBetween(unpackedIndexVectors[i], (byte) 0, maxIndexValue);
            indexVectors[i] = packDoc(type, unpackedIndexVectors[i]);
            MemorySegment.copy(indexVectors[i], 0, indexSegment, ValueLayout.JAVA_BYTE, (long) i * indexLineLength, indexVectorBytes);
        }

        return new TestData(
            unpackedQueryVector,
            queryVector,
            querySegment,
            queryVectorBytes,
            unpackedIndexVectors,
            indexSegment,
            indexVectorBytes
        );
    }

    TestData createTestData(final int numVecs, final int dims, final SimdVecLibrary.BBQType type) {
        return createTestData(numVecs, dims, type, 0);
    }

    public void testInt4Bulk() {
        assumeTrue(notSupportedMsg(), supported());

        final int numVecs = randomIntBetween(2, 101);
        final TestData testData = createTestData(numVecs, size, type);

        float[] expectedScores = new float[numVecs];
        ScalarOperations.bulk(function, testData.unpackedQueryVector, testData.unpackedIndexVectors, expectedScores);

        var bulkScoresSeg = arena.allocate((long) numVecs * Float.BYTES, Float.BYTES);
        nativeSimilarityBulk(testData.indexSegment, testData.querySegment, testData.indexVectorBytes, numVecs, bulkScoresSeg);
        assertScoresEquals(expectedScores, bulkScoresSeg);

        float[] bulkScores = new float[numVecs];
        nativeSimilarityBulk(
            testData.indexSegment,
            testData.querySegment,
            testData.indexVectorBytes,
            numVecs,
            MemorySegment.ofArray(bulkScores)
        );
        assertArrayEquals(expectedScores, bulkScores, 0f);
    }

    public void testBulkMasked() {
        assumeTrue(notSupportedMsg(), supported());

        final int count = randomIntBetween(1, Integer.SIZE);
        final int mask = randomBulkMask(count);
        final TestData testData = createTestData(count, size, type);

        float[] expectedScores = unselectedScores(count);
        ScalarOperations.bulkMasked(function, testData.unpackedQueryVector, testData.unpackedIndexVectors, mask, expectedScores);

        var bulkScoresSeg = unselectedScoresSegment(count);
        nativeSimilarityBulkMasked(
            testData.indexSegment,
            testData.querySegment,
            testData.indexVectorBytes,
            testData.indexVectorBytes,
            mask,
            count,
            bulkScoresSeg
        );
        assertScoresEquals(expectedScores, bulkScoresSeg);
    }

    public void testBulkMaskedWithPitch() {
        assumeTrue(notSupportedMsg(), supported());

        final int count = randomIntBetween(1, Integer.SIZE);
        final int mask = randomBulkMask(count);
        final TestData testData = createTestData(count, size, type, Float.BYTES);

        float[] expectedScores = unselectedScores(count);
        ScalarOperations.bulkMasked(function, testData.unpackedQueryVector, testData.unpackedIndexVectors, mask, expectedScores);

        var bulkScoresSeg = unselectedScoresSegment(count);
        nativeSimilarityBulkMasked(
            testData.indexSegment,
            testData.querySegment,
            testData.indexVectorBytes,
            testData.indexVectorBytes + Float.BYTES,
            mask,
            count,
            bulkScoresSeg
        );
        assertScoresEquals(expectedScores, bulkScoresSeg);
    }

    public void testBulkMaskedRejectsHeapSegments() {
        assumeTrue(notSupportedMsg(), supported());

        final int count = randomIntBetween(1, Integer.SIZE);
        final int mask = randomBulkMask(count);
        final TestData testData = createTestData(count, size, type);

        float[] bulkScores = unselectedScores(count);
        assertRejectsHeapSegments(
            () -> nativeSimilarityBulkMasked(
                testData.indexSegment,
                MemorySegment.ofArray(testData.queryVector),
                testData.indexVectorBytes,
                testData.indexVectorBytes,
                mask,
                count,
                MemorySegment.ofArray(bulkScores)
            )
        );
    }

    public void testBulkMaskedIgnoresVectorsPastTheBlock() {
        assumeTrue(notSupportedMsg(), supported());

        final int count = randomIntBetween(0, Integer.SIZE - 1);
        final int mask = randomInvalidBulkMask(count);
        // vectors and scores for all the 32 positions a mask can select, so that scoring past the block fails the
        // assertions instead of accessing unallocated memory
        final TestData testData = createTestData(Integer.SIZE, size, type);

        float[] expectedScores = unselectedScores(Integer.SIZE);
        ScalarOperations.bulkMasked(
            function,
            testData.unpackedQueryVector,
            testData.unpackedIndexVectors,
            mask & BulkMask.all(count),
            expectedScores
        );

        var bulkScoresSeg = unselectedScoresSegment(Integer.SIZE);
        nativeSimilarityBulkMaskedRaw(
            testData.indexSegment,
            testData.querySegment,
            testData.indexVectorBytes,
            testData.indexVectorBytes,
            mask,
            count,
            bulkScoresSeg
        );
        assertScoresEquals(expectedScores, bulkScoresSeg);
    }

    public void testBulkSparse() {
        assumeTrue(notSupportedMsg(), supported());
        assumeTrue("BulkSparse only used in production for D1Q4 (BBQ)", type == SimdVecLibrary.BBQType.D1Q4);

        final int numVecs = randomIntBetween(2, 101);
        final TestData testData = createTestData(numVecs, size, type);

        var ordinals = new int[numVecs];
        for (int i = 0; i < numVecs; i++) {
            ordinals[i] = randomInt(numVecs - 1);
        }

        float[] expectedScores = new float[numVecs];
        ScalarOperations.bulkSparse(function, testData.unpackedQueryVector, testData.unpackedIndexVectors, ordinals, expectedScores);

        var addressesSeg = arena.allocate(ValueLayout.ADDRESS.byteSize() * numVecs, ValueLayout.ADDRESS.byteAlignment());
        for (int i = 0; i < numVecs; i++) {
            addressesSeg.setAtIndex(
                ValueLayout.ADDRESS,
                i,
                testData.indexSegment.asSlice((long) ordinals[i] * testData.indexVectorBytes, testData.indexVectorBytes)
            );
        }

        var bulkScoresSeg = arena.allocate((long) numVecs * Float.BYTES, Float.BYTES);
        nativeSimilarityBulkSparse(addressesSeg, testData.querySegment, testData.indexVectorBytes, numVecs, bulkScoresSeg);
        assertScoresEquals(expectedScores, bulkScoresSeg);
    }

    public void testBulkSparseScattered() {
        assumeTrue(notSupportedMsg(), supported());
        assumeTrue("BulkSparse only used in production for D1Q4 (BBQ)", type == SimdVecLibrary.BBQType.D1Q4);

        final int numVecs = randomIntBetween(2, 101);
        final int indexVectorBytes = BBQTestUtils.numBytes(size, type.dataBits());
        final int queryVectorBytes = queryBytes(size);

        var unpackedIndexVectors = new byte[numVecs][size];
        var unpackedQueryVector = new byte[size];

        var indexSegments = new MemorySegment[numVecs];
        var querySegment = arena.allocate(queryVectorBytes);

        randomBytesBetween(unpackedQueryVector, (byte) 0, maxQueryValue);
        var queryVector = packQuery(unpackedQueryVector);
        MemorySegment.copy(queryVector, 0, querySegment, ValueLayout.JAVA_BYTE, 0L, queryVectorBytes);

        for (int i = 0; i < numVecs; i++) {
            randomBytesBetween(unpackedIndexVectors[i], (byte) 0, maxIndexValue);
            var indexVector = packDoc(unpackedIndexVectors[i]);
            indexSegments[i] = arena.allocate(indexVectorBytes);
            MemorySegment.copy(indexVector, 0, indexSegments[i], ValueLayout.JAVA_BYTE, 0L, indexVectorBytes);
        }

        var ordinals = new int[numVecs];
        for (int i = 0; i < numVecs; i++) {
            ordinals[i] = randomInt(numVecs - 1);
        }

        float[] expectedScores = new float[numVecs];
        ScalarOperations.bulkSparse(function, unpackedQueryVector, unpackedIndexVectors, ordinals, expectedScores);

        var addressesSeg = arena.allocate(ValueLayout.ADDRESS.byteSize() * numVecs, ValueLayout.ADDRESS.byteAlignment());
        for (int i = 0; i < numVecs; i++) {
            addressesSeg.setAtIndex(ValueLayout.ADDRESS, i, indexSegments[ordinals[i]]);
        }

        var bulkScoresSeg = arena.allocate((long) numVecs * Float.BYTES, Float.BYTES);
        nativeSimilarityBulkSparse(addressesSeg, querySegment, indexVectorBytes, numVecs, bulkScoresSeg);
        assertScoresEquals(expectedScores, bulkScoresSeg);
    }

    public void testBulkSparseIllegalArgs() {
        assumeTrue(notSupportedMsg(), supported());
        assumeTrue("BulkSparse only used in production for D1Q4 (BBQ)", type == SimdVecLibrary.BBQType.D1Q4);
        final int indexVectorBytes = BBQTestUtils.numBytes(size, type.dataBits());
        final int queryVectorBytes = queryBytes(size);
        int count = 3;
        var query = arena.allocate(queryVectorBytes);
        var scores = arena.allocate((long) count * Float.BYTES, Float.BYTES);

        var dummyVec = arena.allocate(indexVectorBytes);
        var addresses = arena.allocate(ValueLayout.ADDRESS.byteSize() * count, ValueLayout.ADDRESS.byteAlignment());
        for (int i = 0; i < count; i++) {
            addresses.setAtIndex(ValueLayout.ADDRESS, i, dummyVec);
        }

        var tooSmallAddrs = arena.allocate(ValueLayout.ADDRESS.byteSize() * (count - 1), ValueLayout.ADDRESS.byteAlignment());
        Exception ex = expectThrows(IOOBE, () -> nativeSimilarityBulkSparse(tooSmallAddrs, query, indexVectorBytes, count, scores));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        var tooSmallQuery = arena.allocate(queryVectorBytes - 1);
        ex = expectThrows(IOOBE, () -> nativeSimilarityBulkSparse(addresses, tooSmallQuery, indexVectorBytes, count, scores));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        var tooSmallScores = arena.allocate((long) count * Float.BYTES - 1);
        ex = expectThrows(IOOBE, () -> nativeSimilarityBulkSparse(addresses, query, indexVectorBytes, count, tooSmallScores));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        ex = expectThrows(IOOBE, () -> nativeSimilarityBulkSparse(addresses, query, indexVectorBytes, -1, scores));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));
    }

    public void testIllegalDims() {
        assumeTrue(notSupportedMsg(), supported());
        var segment = arena.allocate((long) size * 3);

        var ex = expectThrows(IOOBE, () -> nativeSimilarity(segment.asSlice(0L, size), segment.asSlice(size, size), size + 1));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        ex = expectThrows(IOOBE, () -> nativeSimilarity(segment.asSlice(0L, size), segment.asSlice(size, size), -1));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));
    }

    public void testBulkIllegalDims() {
        assumeTrue(notSupportedMsg(), supported());
        var segA = arena.allocate((long) size * 3);
        var segB = arena.allocate((long) size * 3);
        var segS = arena.allocate((long) size * Float.BYTES, Float.BYTES);

        Exception ex = expectThrows(IOOBE, () -> nativeSimilarityBulk(segA, segB, size, 4, segS));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        ex = expectThrows(IOOBE, () -> nativeSimilarityBulk(segA, segB, size, -1, segS));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        ex = expectThrows(IOOBE, () -> nativeSimilarityBulk(segA, segB, -1, 3, segS));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        var tooSmall = arena.allocate((long) 3 * Float.BYTES - 1);
        ex = expectThrows(IOOBE, () -> nativeSimilarityBulk(segA, segB, size, 3, tooSmall));
        assertThat(ex.getMessage(), containsString("out of bounds for length"));
    }

    public void testBulkMaskedIllegalArgs() {
        assumeTrue(notSupportedMsg(), supported());
        final int indexVectorBytes = BBQTestUtils.numBytes(size, type.dataBits());
        final int queryVectorBytes = queryBytes(size);
        final int count = 3;
        var indexSegment = arena.allocate((long) indexVectorBytes * count);
        var query = arena.allocate(queryVectorBytes);
        var scores = arena.allocate((long) Integer.SIZE * Float.BYTES, Float.BYTES);

        // a vector past the end of the block is selected
        Exception ex = expectThrows(
            IAE,
            () -> nativeSimilarityBulkMasked(indexSegment, query, indexVectorBytes, indexVectorBytes, 1 << count, count, scores)
        );
        assertThat(ex.getMessage(), containsString("selects vectors beyond count"));

        // a block larger than the mask
        var largeIndexSegment = arena.allocate((long) indexVectorBytes * (Integer.SIZE + 1));
        var largeScores = arena.allocate((long) (Integer.SIZE + 1) * Float.BYTES, Float.BYTES);
        ex = expectThrows(
            IOOBE,
            () -> nativeSimilarityBulkMasked(largeIndexSegment, query, indexVectorBytes, indexVectorBytes, 1, Integer.SIZE + 1, largeScores)
        );
        assertThat(ex.getMessage(), containsString("out of bounds for length"));

        // a block larger than the dataset
        ex = expectThrows(
            IOOBE,
            () -> nativeSimilarityBulkMasked(indexSegment, query, indexVectorBytes, indexVectorBytes, 1, count + 1, scores)
        );
        assertThat(ex.getMessage(), containsString("out of bounds for length"));
    }

    /** Layout-aware query byte size for the {@link #type} of this test instance. */
    private int queryBytes(int dims) {
        return queryBytes(type, dims);
    }

    /** Layout-aware doc packer for the {@link #type} of this test instance. */
    private byte[] packDoc(byte[] unpacked) {
        return packDoc(type, unpacked);
    }

    /** Layout-aware query packer for the {@link #type} of this test instance. */
    private byte[] packQuery(byte[] unpacked) {
        return packQuery(type, unpacked);
    }

    private static int queryBytes(SimdVecLibrary.BBQType type, int dims) {
        return switch (type.layout()) {
            case STRIPED -> BBQTestUtils.numBytes(dims, type.queryBits());
            case PACKED -> dims;
        };
    }

    private static byte[] packDoc(SimdVecLibrary.BBQType type, byte[] unpacked) {
        return switch (type.layout()) {
            case STRIPED -> BBQTestUtils.packStriped(unpacked, type.dataBits());
            case PACKED -> BBQTestUtils.packQuads(unpacked);
        };
    }

    private static byte[] packQuery(SimdVecLibrary.BBQType type, byte[] unpacked) {
        return switch (type.layout()) {
            case STRIPED -> BBQTestUtils.packStriped(unpacked, type.queryBits());
            case PACKED -> unpacked.clone();
        };
    }

    long nativeSimilarity(MemorySegment a, MemorySegment b, int length) {
        return switch (type) {
            case D1Q1 -> getVectorDistance().dotProductD1Q1(a, b, length);
            case D1Q4 -> getVectorDistance().dotProductD1Q4(a, b, length);
            case D2Q2 -> getVectorDistance().dotProductD2Q2(a, b, length);
            case D2Q4 -> getVectorDistance().dotProductD2Q4(a, b, length);
            case D4Q4 -> getVectorDistance().dotProductD4Q4(a, b, length);
            case D2Q4_PACKED -> getVectorDistance().dotProductD2Q4Packed(a, b, length);
        };
    }

    void nativeSimilarityBulk(MemorySegment a, MemorySegment b, int dims, int count, MemorySegment result) {
        switch (type) {
            case D1Q1 -> getVectorDistance().dotProductD1Q1Bulk(a, b, dims, count, result);
            case D1Q4 -> getVectorDistance().dotProductD1Q4Bulk(a, b, dims, count, result);
            case D2Q2 -> getVectorDistance().dotProductD2Q2Bulk(a, b, dims, count, result);
            case D2Q4 -> getVectorDistance().dotProductD2Q4Bulk(a, b, dims, count, result);
            case D4Q4 -> getVectorDistance().dotProductD4Q4Bulk(a, b, dims, count, result);
            case D2Q4_PACKED -> getVectorDistance().dotProductD2Q4PackedBulk(a, b, dims, count, result);
        }
    }

    void nativeSimilarityBulkMasked(MemorySegment a, MemorySegment b, int dims, int pitch, int mask, int count, MemorySegment result) {
        switch (type) {
            case D1Q1 -> getVectorDistance().dotProductD1Q1BulkMasked(a, b, dims, pitch, mask, count, result);
            case D1Q4 -> getVectorDistance().dotProductD1Q4BulkMasked(a, b, dims, pitch, mask, count, result);
            case D2Q2 -> getVectorDistance().dotProductD2Q2BulkMasked(a, b, dims, pitch, mask, count, result);
            case D2Q4 -> getVectorDistance().dotProductD2Q4BulkMasked(a, b, dims, pitch, mask, count, result);
            case D4Q4 -> getVectorDistance().dotProductD4Q4BulkMasked(a, b, dims, pitch, mask, count, result);
            case D2Q4_PACKED -> getVectorDistance().dotProductD2Q4PackedBulkMasked(a, b, dims, pitch, mask, count, result);
        }
    }

    /** Like {@link #nativeSimilarityBulkMasked}, but skipping the mask validation of the public bindings. */
    void nativeSimilarityBulkMaskedRaw(MemorySegment a, MemorySegment b, int dims, int pitch, int mask, int count, MemorySegment result) {
        switch (type) {
            case D1Q1 -> getVectorDistance().dotProductD1Q1BulkMasked_raw(a, b, dims, pitch, mask, count, result);
            case D1Q4 -> getVectorDistance().dotProductD1Q4BulkMasked_raw(a, b, dims, pitch, mask, count, result);
            case D2Q2 -> getVectorDistance().dotProductD2Q2BulkMasked_raw(a, b, dims, pitch, mask, count, result);
            case D2Q4 -> getVectorDistance().dotProductD2Q4BulkMasked_raw(a, b, dims, pitch, mask, count, result);
            case D4Q4 -> getVectorDistance().dotProductD4Q4BulkMasked_raw(a, b, dims, pitch, mask, count, result);
            case D2Q4_PACKED -> getVectorDistance().dotProductD2Q4PackedBulkMasked_raw(a, b, dims, pitch, mask, count, result);
        }
    }

    void nativeSimilarityBulkSparse(MemorySegment addresses, MemorySegment b, int dims, int count, MemorySegment result) {
        assert type == SimdVecLibrary.BBQType.D1Q4 : "BulkSparse only wired for D1Q4";
        getVectorDistance().dotProductD1Q4BulkSparse(addresses, b, dims, count, result);
    }
}
