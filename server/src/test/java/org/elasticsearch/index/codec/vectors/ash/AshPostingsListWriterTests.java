/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.Version;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidIndex;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidSupplier;
import org.elasticsearch.index.codec.vectors.diskbbq.DocIdsWriter;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.codec.vectors.diskbbq.SoarAssignments;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.index.codec.vectors.cluster.Soar.NO_SOAR_ASSIGNMENT;
import static org.elasticsearch.simdvec.ES940OSQVectorsScorer.BULK_SIZE;
import static org.hamcrest.Matchers.arrayContainingInAnyOrder;

public class AshPostingsListWriterTests extends ESTestCase {

    /**
     * A merge encodes the vectors in ordinal order to a temp file, and writes the posting lists of a flush. The corrections
     * are compared within a tolerance, as two writes of the same input can differ in their last bits.
     */
    public void testAMergeWritesThePostingListsOfAFlush() throws IOException {
        int dims = randomIntBetween(8, 96);
        int nVectors = randomIntBetween(1, 1500);
        int nClusters = randomIntBetween(1, Math.min(nVectors, 12));
        VectorSimilarityFunction similarity = randomFrom(
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT
        );
        IvfSegmentConfig.AshConfig ashConfig = new IvfSegmentConfig.AshConfig(
            randomFrom(0.5f, 1.0f),
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS,
            randomFrom(1, 2, 4),
            0,
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
        );

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < nVectors; i++) {
            vectors.add(AshUtils.randomGaussians(random(), dims));
        }
        float[][] centroids = new float[nClusters][];
        for (int c = 0; c < nClusters; c++) {
            centroids[c] = AshUtils.randomGaussians(random(), dims);
        }
        int[] assignments = new int[nVectors];
        int[] soar = new int[nVectors];
        for (int i = 0; i < nVectors; i++) {
            assignments[i] = randomInt(nClusters - 1);
            soar[i] = nClusters > 1 && randomBoolean()
                ? (assignments[i] + randomIntBetween(1, nClusters - 1)) % nClusters
                : NO_SOAR_ASSIGNMENT;
        }
        boolean skipDocIds = randomBoolean();

        try (Directory dir = newDirectory()) {
            SegmentInfo merged = new SegmentInfo(
                dir,
                Version.LATEST,
                Version.LATEST,
                "_0",
                nVectors,
                false,
                false,
                new Lucene104Codec(),
                Map.of(),
                StringHelper.randomId(),
                new HashMap<>(),
                null
            );
            FieldInfo fieldInfo = fieldInfo(dims, similarity);
            var flushed = write(dir, "flushed", null, fieldInfo, vectors, centroids, assignments, soar, ashConfig, skipDocIds);
            var mergedPostings = write(dir, "merged", merged, fieldInfo, vectors, centroids, assignments, soar, ashConfig, skipDocIds);
            assertEquals(flushed.offsets().size(), mergedPostings.offsets().size());
            int nDims = AsymmetricHashingQuantizer.of(ashConfig, ashConfig.trainingFactor(), null, new NoopCircuitBreaker("test"))
                .nDims(dims);
            int codeBytes = AshCodeLayout.forBits(ashConfig.bitsPerDim()).codeBytes(nDims);
            int corrections = similarity == VectorSimilarityFunction.EUCLIDEAN ? 4 : 2;
            try (
                IndexInput expected = dir.openInput("flushed", IOContext.DEFAULT);
                IndexInput actual = dir.openInput("merged", IOContext.DEFAULT)
            ) {
                for (int c = 0; c < nClusters; c++) {
                    assertEquals(flushed.offsets().get(c), mergedPostings.offsets().get(c));
                    assertEquals(flushed.lengths().get(c), mergedPostings.lengths().get(c));
                    expected.seek(flushed.offsets().get(c));
                    actual.seek(mergedPostings.offsets().get(c));
                    assertPostingListEquals(expected, actual, skipDocIds, codeBytes, corrections);
                }
            }
            // the temp file is gone
            assertThat(dir.listAll(), arrayContainingInAnyOrder("flushed", "merged"));
        }
    }

    private static void assertPostingListEquals(IndexInput expected, IndexInput actual, boolean skipDocIds, int codeBytes, int corrections)
        throws IOException {
        int size = expected.readVInt();
        assertEquals(size, actual.readVInt());
        assertEquals(expected.readVInt(), actual.readVInt());
        assertEquals(expected.readInt(), actual.readInt());
        byte encoding = expected.readByte();
        assertEquals(encoding, actual.readByte());
        DocIdsWriter idsReader = new DocIdsWriter();
        int[] expectedDocs = new int[BULK_SIZE];
        int[] actualDocs = new int[BULK_SIZE];
        for (int written = 0; written < size; written += BULK_SIZE) {
            int blockSize = Math.min(BULK_SIZE, size - written);
            if (skipDocIds == false) {
                idsReader.readInts(expected, blockSize, encoding, expectedDocs);
                idsReader.readInts(actual, blockSize, encoding, actualDocs);
                assertArrayEquals(expectedDocs, actualDocs);
            }
            byte[] expectedCodes = new byte[blockSize * codeBytes];
            byte[] actualCodes = new byte[blockSize * codeBytes];
            expected.readBytes(expectedCodes, 0, expectedCodes.length);
            actual.readBytes(actualCodes, 0, actualCodes.length);
            assertArrayEquals(expectedCodes, actualCodes);
            for (int i = 0; i < blockSize * corrections; i++) {
                float e = Float.intBitsToFloat(expected.readInt());
                float a = Float.intBitsToFloat(actual.readInt());
                assertEquals(e, a, 1e-4f * Math.max(1f, Math.abs(e)));
            }
        }
    }

    private static AshPostingsListWriter.PostingsOffsetAndLength write(
        Directory dir,
        String name,
        SegmentInfo mergedSegment,
        FieldInfo fieldInfo,
        List<float[]> vectors,
        float[][] centroids,
        int[] assignments,
        int[] soar,
        IvfSegmentConfig.AshConfig ashConfig,
        boolean skipDocIds
    ) throws IOException {
        int dims = fieldInfo.getVectorDimension();
        try (IndexOutput out = dir.createOutput(name, IOContext.DEFAULT)) {
            return new AshPostingsListWriter().buildAndWrite(
                fieldInfo,
                CentroidSupplier.fromArray(centroids, CentroidIndex.NO_INDEX, dims),
                FloatVectorValues.fromFloats(vectors, dims),
                out,
                0,
                assignments,
                new SoarAssignments(soar),
                ashConfig,
                null,
                fieldInfo.getVectorSimilarityFunction(),
                skipDocIds,
                new AshPostingsListWriter.ProjectionSource.Train(),
                ashConfig.trainingFactor(),
                new NoopCircuitBreaker("test"),
                mergedSegment
            );
        }
    }

    private static FieldInfo fieldInfo(int dims, VectorSimilarityFunction similarity) {
        return new FieldInfo(
            "field",
            0,
            false,
            false,
            false,
            IndexOptions.NONE,
            DocValuesType.NONE,
            DocValuesSkipIndexType.NONE,
            -1,
            Map.of(),
            0,
            0,
            0,
            dims,
            VectorEncoding.FLOAT32,
            similarity,
            false,
            false
        );
    }
}
