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
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests for {@link AshProjectionMatrix}.
 */
public class AshProjectionMatrixTests extends ESTestCase {

    public void testQueryProjectionAccountingAcrossReaders() throws IOException {
        try (Directory dir = ShardCodecStateDirectory.wrap(newDirectory())) {
            var shared = AshProjectionMatrix.readQueryProjection(serialize(seeded(64, 32, randomLong())));
            long before;
            try (var first = new AshQueryProjection.Tracker(dir)) {
                before = ShardCodecStateDirectory.ramBytesUsed(dir);
                try (var second = new AshQueryProjection.Tracker(dir)) {
                    // Multiple fields can load the same seeded projection concurrently in either reader.
                    startInParallel(6, i -> (i % 2 == 0 ? first : second).track(shared));
                    assertEquals(before + shared.ramBytesUsed(), ShardCodecStateDirectory.ramBytesUsed(dir));
                }
                // The shard can become idle while a reader still retains its query projection.
                ((ShardCodecStateDirectory) dir).releaseTransientState();
                assertEquals(before + shared.ramBytesUsed(), ShardCodecStateDirectory.ramBytesUsed(dir));
            }
            assertEquals(before, ShardCodecStateDirectory.ramBytesUsed(dir));
        }
    }

    public void testSeededProjectionMemoryIsSharedAcrossShards() throws IOException {
        try (
            Directory left = ShardCodecStateDirectory.wrap(newDirectory());
            Directory right = ShardCodecStateDirectory.wrap(newDirectory())
        ) {
            var matrix = seeded(64, 32, randomLong());
            var shared = AshProjectionMatrix.readQueryProjection(serialize(matrix));
            long bytes = shared.ramBytesUsed();
            long leftBase;
            long rightBase;
            try (var first = new AshQueryProjection.Tracker(left)) {
                leftBase = ShardCodecStateDirectory.ramBytesUsed(left);
                first.track(shared);
                assertEquals(leftBase + bytes, ShardCodecStateDirectory.ramBytesUsed(left));
                try (var second = new AshQueryProjection.Tracker(right)) {
                    rightBase = ShardCodecStateDirectory.ramBytesUsed(right);
                    assertSame(shared, second.track(AshProjectionMatrix.readQueryProjection(serialize(matrix))));
                    try (var another = new AshQueryProjection.Tracker(left)) {
                        another.track(shared);
                        assertEquals(leftBase + bytes / 2, ShardCodecStateDirectory.ramBytesUsed(left));
                        assertEquals(rightBase + bytes / 2, ShardCodecStateDirectory.ramBytesUsed(right));
                    }
                    assertEquals(leftBase + bytes / 2, ShardCodecStateDirectory.ramBytesUsed(left));
                }
                assertEquals(rightBase, ShardCodecStateDirectory.ramBytesUsed(right));
                assertEquals(leftBase + bytes, ShardCodecStateDirectory.ramBytesUsed(left));
            }
            assertEquals(leftBase, ShardCodecStateDirectory.ramBytesUsed(left));
        }
    }

    public void testDimAccessors() {
        int originalDim = 768;
        int nDims = 384;
        float[] wT = new float[originalDim * nDims];
        AshProjectionMatrix pm = matrix(wT, originalDim, nDims);
        assertEquals(originalDim, pm.originalDim());
        assertEquals(nDims, pm.nDims());
    }

    public void testSerializationRoundtrip() throws IOException {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(2, originalDim);
        float[] wT = AshUtils.randomGaussians(random(), originalDim * nDims);

        AshProjectionMatrix original = matrix(wT, originalDim, nDims);

        AshProjectionMatrix restored = writeAndRead(original);

        assertEquals(originalDim, restored.originalDim());
        assertEquals(nDims, restored.nDims());
        assertArrayEquals(wT, restored.wT(), 0f);
    }

    public void testProjectQueryApproximatesFloatProjection() {
        int originalDim = randomIntBetween(64, 1024);
        int nDims = randomIntBetween(32, originalDim);
        float[] wT = AshUtils.randomGaussians(random(), originalDim * nDims);
        AshUtils.qrOrthogonalize(wT, originalDim, nDims);
        AshProjectionMatrix pm = matrix(wT, originalDim, nDims);
        float[] query = VectorTestUtils.randomFloatVector(originalDim);

        float[] expected = ESVectorUtil.matrixVectorMultiply(wT, nDims, originalDim, query);
        float[] projected = AshQueryProjection.quantize(pm.id(), wT, originalDim, nDims).projectQuery(query);

        double errorSq = 0;
        double expectedSq = 0;
        for (int j = 0; j < nDims; j++) {
            errorSq += Math.pow(projected[j] - expected[j], 2);
            expectedSq += Math.pow(expected[j], 2);
        }
        // int8 rounding of both the query and W^T, relative to the largest magnitude in each
        assertThat(Math.sqrt(errorSq / expectedSq), lessThan(0.03));
    }

    public void testProjectZeroQuery() throws IOException {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(2, originalDim);
        float[] wT = AshUtils.randomGaussians(random(), originalDim * nDims);
        AshProjectionMatrix pm = matrix(wT, originalDim, nDims);

        assertThat(AshProjectionMatrix.readQueryProjection(serialize(pm)).projectQuery(new float[originalDim]), equalTo(new float[nDims]));
    }

    public void testByteSizeMatchesActualSerialized() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        float[] wT = AshUtils.randomGaussians(random(), originalDim * nDims);

        AshProjectionMatrix pm = matrix(wT, originalDim, nDims);

        ByteBuffersDataOutput dataOut = new ByteBuffersDataOutput();
        try (ByteBuffersIndexOutput out = new ByteBuffersIndexOutput(dataOut, "test", "test")) {
            pm.write(out);
        }

        // dims, kind, id, training sample size, retained energy, then W^T
        long expectedSize = Integer.BYTES * 2L + Byte.BYTES + Long.BYTES * 2L + Integer.BYTES + Float.BYTES + (long) originalDim * nDims
            * Float.BYTES;
        assertEquals(expectedSize, pm.byteSize());
        assertEquals(pm.byteSize(), dataOut.size());
    }

    public void testIdentityRoundTrips() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        float[] wT = AshUtils.randomGaussians(random(), originalDim * nDims);
        UUID id = UUID.randomUUID();
        int trainingSampleSize = randomIntBetween(0, 100_000);
        float retainedEnergy = randomFloat();

        AshProjectionMatrix original = AshProjectionMatrix.of(wT, originalDim, nDims, id, trainingSampleSize, retainedEnergy);
        AshProjectionMatrix restored = writeAndRead(original);
        assertThat(restored.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        assertEquals(id, restored.id());
        assertEquals(trainingSampleSize, restored.trainingSampleSize());
        assertThat(restored.retainedEnergy(), equalTo(retainedEnergy));
        assertEquals(originalDim, restored.originalDim());
        assertEquals(nDims, restored.nDims());
        assertArrayEquals(wT, restored.wT(), 0f);
    }

    public void testLearnedFromAtLeast() {
        int required = randomIntBetween(1, 100_000);
        UUID id = UUID.randomUUID();
        AshProjectionMatrix.Kind learned = AshProjectionMatrix.Kind.LEARNED;
        assertThat(new AshProjectionMatrix.Header(4, 2, learned, id, required, 0f).learnedFromAtLeast(required), is(true));
        assertThat(new AshProjectionMatrix.Header(4, 2, learned, id, required + 1, 0f).learnedFromAtLeast(required), is(true));
        assertThat(new AshProjectionMatrix.Header(4, 2, learned, id, required - 1, 0f).learnedFromAtLeast(required), is(false));
        assertThat(
            new AshProjectionMatrix.Header(4, 2, AshProjectionMatrix.Kind.SEEDED, id, required, 0f).learnedFromAtLeast(required),
            is(false)
        );
    }

    public void testRequireShape() {
        int originalDim = randomIntBetween(2, 50);
        int nDims = randomIntBetween(1, originalDim);
        AshProjectionMatrix pm = matrix(new float[originalDim * nDims], originalDim, nDims);
        pm.requireShape(originalDim, nDims);
        expectThrows(IllegalArgumentException.class, () -> pm.requireShape(originalDim + 1, nDims));
        expectThrows(IllegalArgumentException.class, () -> pm.requireShape(originalDim, nDims + 1));
    }

    public void testRejectsNegativeTrainingSampleSize() {
        expectThrows(IllegalArgumentException.class, () -> AshProjectionMatrix.of(new float[8], 4, 2, UUID.randomUUID(), -1, 0f));
    }

    public void testRejectsNegativeOrNonFiniteRetainedEnergy() {
        for (float retainedEnergy : new float[] { -0.1f, Float.NaN, Float.POSITIVE_INFINITY }) {
            expectThrows(
                IllegalArgumentException.class,
                () -> AshProjectionMatrix.of(new float[8], 4, 2, UUID.randomUUID(), 0, retainedEnergy)
            );
        }
    }

    public void testEmptyMatrix() throws IOException {
        AshProjectionMatrix pm = matrix(new float[0], 0, 0);
        assertEquals(0, pm.originalDim());
        assertEquals(0, pm.nDims());

        AshProjectionMatrix restored = writeAndRead(pm);
        assertEquals(0, restored.originalDim());
        assertEquals(0, restored.nDims());
    }

    public void testReadQueryProjectionQuantizesRowsAsTheyAreRead() throws IOException {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(2, originalDim);
        AshProjectionMatrix pm = matrix(AshUtils.randomGaussians(random(), originalDim * nDims), originalDim, nDims);

        // the reader never holds more than a row of the float W^T, which this input checks, and reads all of W^T through it
        AtomicLong floatsRead = new AtomicLong();
        IndexInput rowByRow = new FilterIndexInput("row by row", serialize(pm)) {
            @Override
            public void readFloats(float[] dst, int offset, int len) throws IOException {
                assertThat("read at most a row of W^T at a time", len, lessThanOrEqualTo(originalDim));
                assertThat("into a buffer of a row", dst.length, lessThanOrEqualTo(originalDim));
                floatsRead.addAndGet(len);
                in.readFloats(dst, offset, len);
            }
        };
        AshQueryProjection read = AshProjectionMatrix.readQueryProjection(rowByRow);
        assertThat("all of W^T was read through readFloats", floatsRead.get(), equalTo((long) originalDim * nDims));
        AshQueryProjection expected = AshQueryProjection.quantize(pm.id(), pm.wT(), originalDim, nDims);
        assertThat(read.id(), equalTo(pm.id()));
        assertThat(read.originalDim(), equalTo(originalDim));
        assertThat(read.nDims(), equalTo(nDims));
        float[] query = VectorTestUtils.randomFloatVector(originalDim);
        assertThat(read.projectQuery(query), equalTo(expected.projectQuery(query)));
    }

    public void testSeededStoresOnlyItsSeed() throws IOException {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(2, originalDim);
        AshProjectionMatrix seeded = seeded(originalDim, nDims, randomLong());
        assertThat(seeded.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        assertThat(seeded.trainingSampleSize(), equalTo(0));
        assertThat(serialize(seeded).length(), equalTo(seeded.byteSize()));
        assertThat("the header, then the seed", seeded.byteSize(), equalTo((long) headerSize() + Long.BYTES));

        AshProjectionMatrix restored = AshProjectionMatrix.read(serialize(seeded));
        assertThat(restored.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        assertThat(restored.id(), equalTo(seeded.id()));
        assertThat(restored.wT(), equalTo(seeded.wT()));
    }

    public void testSeededIdDependsOnShapeAndSeedOnly() {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(3, originalDim);
        long seed = randomLong();
        UUID id = seeded(originalDim, nDims, seed).id();
        assertThat("a name-based UUID", id.version(), equalTo(3));
        assertThat(SeededProjections.id(originalDim, nDims, seed), equalTo(id));
        assertThat(seeded(originalDim, nDims, seed + 1).id(), not(equalTo(id)));
        assertThat(seeded(originalDim, nDims - 1, seed).id(), not(equalTo(id)));
    }

    public void testSeededProjectionIsSharedWhileInUse() throws IOException {
        int originalDim = randomIntBetween(4, 100);
        int nDims = randomIntBetween(2, originalDim);
        long seed = randomLong();
        AshProjectionMatrix seeded = seeded(originalDim, nDims, seed);
        assertThat(seeded(originalDim, nDims, seed).wT(), sameInstance(seeded.wT()));
        AshQueryProjection first = AshProjectionMatrix.readQueryProjection(serialize(seeded));
        assertThat(AshProjectionMatrix.readQueryProjection(serialize(seeded)), sameInstance(first));
        assertThat(first.id(), equalTo(seeded.id()));
        float[] query = VectorTestUtils.randomFloatVector(originalDim);
        assertThat(
            first.projectQuery(query),
            equalTo(AshQueryProjection.quantize(seeded.id(), seeded.wT(), originalDim, nDims).projectQuery(query))
        );
    }

    /**
     * Segments store only the seed of a seeded projection, so its generation is part of the format: this pins the
     * projection generated from a fixed seed, and fails if generation changes, which requires a new format version. The
     * expected values have to be written down rather than computed, or the test would compare the generator with itself.
     * <p>
     * Rather than pin entries, it pins a checksum of each block of rows that {@link AshUtils#orthonormalizeRows}
     * orthonormalizes together, so that every entry counts, including those of rows projected off an earlier block. Each
     * entry is weighted by its position in the block, so that entries moving between rows or columns change it too. Checksums are
     * pinned within a tolerance, as vectorized arithmetic can round differently on different machines, far below what a
     * change to the algorithm would move them by. The id is pure arithmetic on the shape and seed, so it is pinned exactly.
     */
    public void testSeededProjectionIsPinned() {
        int originalDim = 256;
        int nDims = 160;
        assertThat("rows in two blocks", nDims, greaterThan(AshUtils.ORTHONORMALIZE_BLOCK));
        AshProjectionMatrix seeded = seeded(originalDim, nDims, 42L);
        assertThat(seeded.id(), equalTo(UUID.fromString("b05ce603-1141-3c55-a436-335a3ebb859b")));
        double[] checksums = blockChecksums(seeded.wT(), originalDim, nDims);
        assertThat(checksums.length, equalTo(2));
        assertThat("first block", checksums[0], closeTo(-5542.0306, 1.0));
        assertThat("second block", checksums[1], closeTo(29724.1558, 1.0));
    }

    /** Sums each block of rows of W^T, each entry weighted by its position in the block plus one. */
    private static double[] blockChecksums(float[] wT, int originalDim, int nDims) {
        int block = AshUtils.ORTHONORMALIZE_BLOCK;
        double[] checksums = new double[(nDims + block - 1) / block];
        for (int row = 0; row < nDims; row++) {
            for (int col = 0; col < originalDim; col++) {
                long positionInBlock = (long) (row % block) * originalDim + col;
                checksums[row / block] += (positionInBlock + 1) * (double) wT[row * originalDim + col];
            }
        }
        return checksums;
    }

    public void testRejectsUnknownKind() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        byte[] bytes = bytes(matrix(AshUtils.randomGaussians(random(), originalDim * nDims), originalDim, nDims));
        // the kind follows the two dimensions: learned is 1, seeded is 2, and every other byte, including 0 for the stored
        // but unlearned matrices of older snapshot builds, is unknown
        for (int kind = Byte.MIN_VALUE; kind <= Byte.MAX_VALUE; kind++) {
            if (kind != 1 && kind != 2) {
                bytes[2 * Integer.BYTES] = (byte) kind;
                expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.readHeader(input(bytes)));
            }
        }
    }

    public void testRejectsCorruptSampleSizeAndRetainedEnergy() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        byte[] valid = bytes(matrix(AshUtils.randomGaussians(random(), originalDim * nDims), originalDim, nDims));
        // after the dimensions, the kind and the id
        int sampleSizeOffset = 2 * Integer.BYTES + Byte.BYTES + 2 * Long.BYTES;
        byte[] negativeSampleSize = valid.clone();
        ByteBuffer.wrap(negativeSampleSize).order(ByteOrder.LITTLE_ENDIAN).putInt(sampleSizeOffset, -randomIntBetween(1, 1000));
        expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.readHeader(input(negativeSampleSize)));
        expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.read(input(negativeSampleSize)));
        for (float retainedEnergy : new float[] { -0.5f, Float.NaN, Float.POSITIVE_INFINITY }) {
            byte[] corrupt = valid.clone();
            ByteBuffer.wrap(corrupt).order(ByteOrder.LITTLE_ENDIAN).putFloat(sampleSizeOffset + Integer.BYTES, retainedEnergy);
            expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.readHeader(input(corrupt)));
            expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.read(input(corrupt)));
        }
    }

    public void testRejectsMismatchedSeededId() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        long seed = randomLong();
        // the header of one seeded projection, with the seed of another
        byte[] bytes = bytes(seeded(originalDim, nDims, seed));
        byte[] otherSeed = bytes(seeded(originalDim, nDims, seed + 1));
        System.arraycopy(otherSeed, headerSize(), bytes, headerSize(), Long.BYTES);
        expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.read(input(bytes)));
        expectThrows(CorruptIndexException.class, () -> AshProjectionMatrix.readQueryProjection(input(bytes)));
    }

    public void testHeaderIsReadWithoutTheMatrix() throws IOException {
        int originalDim = randomIntBetween(4, 50);
        int nDims = randomIntBetween(2, originalDim);
        AshProjectionMatrix pm = AshProjectionMatrix.of(
            AshUtils.randomGaussians(random(), originalDim * nDims),
            originalDim,
            nDims,
            UUID.randomUUID(),
            randomIntBetween(0, 1000),
            randomFloat()
        );
        IndexInput in = serialize(pm);
        AshProjectionMatrix.Header header = AshProjectionMatrix.readHeader(in);
        assertThat(
            header,
            equalTo(
                new AshProjectionMatrix.Header(
                    originalDim,
                    nDims,
                    AshProjectionMatrix.Kind.LEARNED,
                    pm.id(),
                    pm.trainingSampleSize(),
                    pm.retainedEnergy()
                )
            )
        );
        assertThat("only the header was read", in.getFilePointer(), equalTo((long) headerSize()));
    }

    /** The size of the header of a serialized matrix, which the matrix or seed follows. */
    private static int headerSize() {
        return (int) (seeded(4, 2, 0L).byteSize() - Long.BYTES);
    }

    private static AshProjectionMatrix seeded(int originalDim, int nDims, long seed) {
        return AshProjectionMatrix.seeded(originalDim, nDims, seed, null);
    }

    /** A learned matrix with a new id and no recorded sample. */
    private static AshProjectionMatrix matrix(float[] wT, int originalDim, int nDims) {
        return AshProjectionMatrix.of(wT, originalDim, nDims, UUID.randomUUID(), 0, 0f);
    }

    private AshProjectionMatrix writeAndRead(AshProjectionMatrix pm) throws IOException {
        return AshProjectionMatrix.read(serialize(pm));
    }

    private static IndexInput serialize(AshProjectionMatrix pm) throws IOException {
        return input(bytes(pm));
    }

    private static byte[] bytes(AshProjectionMatrix pm) throws IOException {
        ByteBuffersDataOutput dataOut = new ByteBuffersDataOutput();
        try (ByteBuffersIndexOutput out = new ByteBuffersIndexOutput(dataOut, "test", "test")) {
            pm.write(out);
        }
        return dataOut.toArrayCopy();
    }

    private static IndexInput input(byte[] bytes) {
        return new ByteArrayIndexInput("test", bytes);
    }
}
