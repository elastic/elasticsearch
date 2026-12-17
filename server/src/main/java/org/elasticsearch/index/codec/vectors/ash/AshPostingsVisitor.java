/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.PostingMetadata;
import org.elasticsearch.index.codec.vectors.diskbbq.SlicedBlockRange;
import org.elasticsearch.search.vectors.QueryTransformCache;
import org.elasticsearch.simdvec.AshBlockScorer;
import org.elasticsearch.simdvec.AshD4Q8;
import org.elasticsearch.simdvec.AshFastScan;
import org.elasticsearch.simdvec.AshPreparedQuery;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.simdvec.ScoringQuery;

import java.io.IOException;
import java.util.UUID;

import static org.elasticsearch.simdvec.ES940OSQVectorsScorer.BULK_SIZE;

/**
 * PostingVisitor for ASH-encoded posting lists.
 * <p>
 * The on-disk format per block is:
 * <pre>
 *   [docIds][packed_codes × blockSize]
 *   [scales × blockSize][offsets × blockSize]
 *   [vecCentroidDots × blockSize][vecCentroidSqDists × blockSize]   (EUCLIDEAN only)
 * </pre>
 * The codes of 1 and 2 bit vectors are in the {@link AshFastScan} block layout, those of 4 bit vectors in the
 * {@link AshD4Q8} layout. Corrections are little-endian floats in SoA (Structure of Arrays) layout: each correction field
 * is stored contiguously for all vectors in the block, like the OSQ corrections.
 * <p>
 * The projected query is prepared once per query and projection matrix, as {@link AshFastScan} lookup tables or an
 * {@link AshD4Q8} int8 query, and an {@link AshBlockScorer} scores the codes of a block against it, reading directly from the
 * {@link IndexInput} to avoid heap copies when backed by mmap. Both account for the centering of the codes, so a vector's
 * approximate dot product only needs its scale and offset.
 * <p>
 * EUCLIDEAN scoring implements the ASH paper Appendix A (Eq. A.2):
 * <pre>
 *   ‖q - x‖² = ‖q - μ*‖² + ‖x - μ*‖² - 2·(⟨q,x⟩ - ⟨μ*,x⟩ - ⟨q,μ*⟩ + ‖μ*‖²)
 * </pre>
 */
public class AshPostingsVisitor extends IVFVectorsReader.BulkPostingVisitor {

    /** Bytes of correction data per vector: scale and offset, plus vecCentroidDot and vecCentroidSqDist for EUCLIDEAN. */
    private static int correctionBytes(VectorSimilarityFunction similarityFunction) {
        return similarityFunction == VectorSimilarityFunction.EUCLIDEAN ? 4 * Float.BYTES : 2 * Float.BYTES;
    }

    /**
     * Factory method that creates a fully-configured {@link AshPostingsVisitor}, encapsulating query projection and
     * preparation, and scorer selection.
     *
     * @param projection the projection of queries through the segment's W
     * @param query the raw query vector
     * @param similarityFunction the vector similarity function for score conversion
     * @param indexInput input for reading posting list data (must be unwrapped for MemorySegment access)
     * @param acceptDocs live docs filter
     * @param layout the layout of the document codes
     * @param centroidReader function mapping centroid ordinal to float[] centroid vector
     * @param transformCache the query's cache of transformed queries, to reuse the prepared query of another
     *                         segment with the same projection matrix, or {@link QueryTransformCache#NONE} to prepare it
     *                         for this segment alone
     * @return a configured visitor
     */
    public static AshPostingsVisitor create(
        AshQueryProjection projection,
        float[] query,
        VectorSimilarityFunction similarityFunction,
        IndexInput indexInput,
        Bits acceptDocs,
        AshCodeLayout layout,
        CheckedIntFunction<float[], IOException> centroidReader,
        QueryTransformCache transformCache
    ) throws IOException {
        AshPreparedQuery preparedQuery = transformCache.getSharedQuery(
            new ProjectedQueryKey(projection.id(), layout),
            () -> prepareQuery(projection, query, layout)
        );
        AshBlockScorer scorer = layout.scorer(indexInput, projection.nDims());
        return new AshPostingsVisitor(
            query,
            similarityFunction,
            scorer,
            preparedQuery,
            indexInput,
            acceptDocs,
            layout.codeBytes(projection.nDims()),
            centroidReader
        );
    }

    /**
     * Factory method that creates a sliced {@link AshPostingsVisitor} for flushed sliced segments
     * ({@code numSlices == 0}). The returned visitor translates vector ordinals to doc IDs via
     * {@link KnnVectorValues#ordToDoc} and restricts scoring to the {@code [startDoc, endDoc)} range.
     *
     * @param projection the projection of queries through the segment's W
     * @param query the raw query vector
     * @param similarityFunction the vector similarity function for score conversion
     * @param indexInput input for reading posting list data (must be unwrapped for MemorySegment access)
     * @param acceptDocs live docs filter
     * @param layout the layout of the document codes
     * @param centroidReader function mapping centroid ordinal to float[] centroid vector
     * @param vectorValues vector values for ordinal-to-doc translation in the sliced path
     * @param startDoc inclusive start of the slice doc range
     * @param endDoc exclusive end of the slice doc range
     * @param transformCache the query's cache of transformed queries, to reuse the prepared query
     *                         of another segment or named slice with the same projection matrix, or
     *                         {@link QueryTransformCache#NONE} to prepare it for this named slice alone
     * @return a configured sliced visitor
     */
    public static AshPostingsVisitor createSliced(
        AshQueryProjection projection,
        float[] query,
        VectorSimilarityFunction similarityFunction,
        IndexInput indexInput,
        Bits acceptDocs,
        AshCodeLayout layout,
        CheckedIntFunction<float[], IOException> centroidReader,
        KnnVectorValues vectorValues,
        int startDoc,
        int endDoc,
        QueryTransformCache transformCache
    ) throws IOException {
        AshPostingsVisitor base = create(
            projection,
            query,
            similarityFunction,
            indexInput,
            acceptDocs,
            layout,
            centroidReader,
            transformCache
        );
        return new SlicedAshPostingsVisitor(base, vectorValues, startDoc, endDoc);
    }

    /**
     * Key of a prepared query in a query's {@link QueryTransformCache}. It leaves out the query vector, as the cache holds
     * those of a single vector: two segments whose projections have the same id have the same W, so they project the query
     * the same way, and with the same layout they prepare it the same way.
     */
    record ProjectedQueryKey(UUID matrixId, AshCodeLayout layout) {}

    /** Projects the query through W and prepares it for codes in {@code layout}. */
    static AshPreparedQuery prepareQuery(AshQueryProjection projection, float[] query, AshCodeLayout layout) {
        // queryTransformed = W^T @ query
        return layout.prepareQuery(projection.projectQuery(query), projection.nDims());
    }

    // package-private: accessed by SlicedAshPostingsVisitor
    final int packedCodeBytes;
    // bytes of a vector's codes and corrections
    final int bytesPerVector;
    final VectorSimilarityFunction similarityFunction;

    // Raw query vector — retained for exact centroid dot products at query time
    final float[] query;

    // Centroid lookup: ordinal → float[] centroid vector (reads from centroid file)
    final CheckedIntFunction<float[], IOException> centroidReader;

    // The scorer and the prepared query it scores against
    final AshBlockScorer scorer;
    final AshPreparedQuery preparedQuery;

    // Per-vector corrections of a block, read field by field
    private final float[] scales = new float[BULK_SIZE];
    private final float[] offsets = new float[BULK_SIZE];
    private final float[] vecCentroidDots = new float[BULK_SIZE];
    private final float[] vecCentroidSqDists = new float[BULK_SIZE];

    // Per-posting-list state
    int vectors;
    private float currentQueryDotCentroid;
    // EUCLIDEAN per-posting-list state (Appendix A, Eq. A.2)
    private float currentQueryCentroidSqDist;
    private float currentCentroidNormSq;

    /**
     * @param query the raw query vector
     * @param similarityFunction the vector similarity function for score conversion
     * @param scorer the scorer to use for reading and scoring packed codes
     * @param preparedQuery the prepared query the scorer scores against
     * @param indexInput input for reading posting list data (doc IDs, corrections)
     * @param acceptDocs live docs filter
     * @param packedCodeBytes bytes of packed codes per vector
     * @param centroidReader function mapping centroid ordinal to float[] centroid vector
     */
    AshPostingsVisitor(
        float[] query,
        VectorSimilarityFunction similarityFunction,
        AshBlockScorer scorer,
        AshPreparedQuery preparedQuery,
        IndexInput indexInput,
        Bits acceptDocs,
        int packedCodeBytes,
        CheckedIntFunction<float[], IOException> centroidReader
    ) {
        super(indexInput, acceptDocs, BULK_SIZE);
        this.packedCodeBytes = packedCodeBytes;
        this.bytesPerVector = packedCodeBytes + correctionBytes(similarityFunction);
        this.similarityFunction = similarityFunction;
        this.query = query;
        this.centroidReader = centroidReader;
        this.scorer = scorer;
        this.preparedQuery = preparedQuery;
    }

    @Override
    public int resetPostingsScorer(PostingMetadata metadata) throws IOException {
        indexInput.seek(metadata.offset());
        vectors = indexInput.readVInt();
        int centroidOrd = indexInput.readVInt();

        // Compute exact query·centroid dot product from the real centroid vector
        float[] centroid = centroidReader.apply(centroidOrd);
        currentQueryDotCentroid = ESVectorUtil.dotProduct(query, centroid);

        // Read centroid norm squared from header; compute ‖q-μ*‖² for EUCLIDEAN
        currentCentroidNormSq = Float.intBitsToFloat(indexInput.readInt());
        if (similarityFunction == VectorSimilarityFunction.EUCLIDEAN) {
            currentQueryCentroidSqDist = ESVectorUtil.squareDistance(query, centroid);
        }

        docEncoding = indexInput.readByte();
        docBase = 0;

        return vectors;
    }

    @Override
    public int visit(KnnCollector knnCollector) throws IOException {
        int scoredDocs = 0;

        int limit = vectors - BULK_SIZE + 1;
        int i = 0;
        for (; i < limit; i += BULK_SIZE) {
            scoredDocs += processBlock(knnCollector, BULK_SIZE);
        }
        // Tail
        if (i < vectors) {
            int tailSize = vectors - i;
            scoredDocs += processBlock(knnCollector, tailSize);
        }
        if (scoredDocs > 0) {
            knnCollector.incVisitedCount(scoredDocs);
        }
        return scoredDocs;
    }

    private int processBlock(KnnCollector knnCollector, int blockSize) throws IOException {
        int mask = readDocsToScore(blockSize);
        int docsToScore = Integer.bitCount(mask);
        if (docsToScore == 0) {
            // Skip the entire block: codes + corrections
            indexInput.skipBytes((long) blockSize * bytesPerVector);
            return 0;
        }

        // Step 1: Read packed codes via the scorer, which gives raw scores; the prepared query maps them to dot products
        ScoringQuery scorerQuery = preparedQuery.query();
        if (docsToScore < blockSize) {
            scorer.scoreBulkMasked(scorerQuery, mask, scores, blockSize);
        } else {
            scorer.scoreBulk(scorerQuery, blockSize, scores);
        }

        // Step 2: Read corrections in SoA order (IndexInput is now past the codes, at the corrections)
        indexInput.readFloats(scales, 0, blockSize);
        indexInput.readFloats(offsets, 0, blockSize);
        if (similarityFunction == VectorSimilarityFunction.EUCLIDEAN) {
            indexInput.readFloats(vecCentroidDots, 0, blockSize);
            indexInput.readFloats(vecCentroidSqDists, 0, blockSize);
        }

        // Step 3: Apply per-vector corrections and similarity conversion
        float maxScore = Float.NEGATIVE_INFINITY;
        for (int j = 0; j < blockSize; j++) {
            if (docIdsScratch[j] != -1) {
                float approxDotProduct = Math.fma(preparedQuery.dotProduct(scores[j]), scales[j], currentQueryDotCentroid + offsets[j]);
                scores[j] = score(approxDotProduct, j);
                if (scores[j] > maxScore) {
                    maxScore = scores[j];
                }
            }
        }

        if (knnCollector.minCompetitiveSimilarity() < maxScore) {
            collectBulk(knnCollector, blockSize, mask, docsToScore, maxScore);
        }
        return docsToScore;
    }

    /** Converts the approximate dot product of vector {@code j} of the block to its score. */
    private float score(float dotProduct, int j) {
        return switch (similarityFunction) {
            case EUCLIDEAN -> {
                float sqDist = Math.fma(
                    -2,
                    dotProduct - vecCentroidDots[j] - currentQueryDotCentroid + currentCentroidNormSq,
                    currentQueryCentroidSqDist + vecCentroidSqDists[j]
                );
                yield 1 / (1 + Math.max(0, sqDist));
            }
            case COSINE, DOT_PRODUCT -> VectorUtil.normalizeToUnitInterval(dotProduct);
            case MAXIMUM_INNER_PRODUCT -> VectorUtil.scaleMaxInnerProductScore(dotProduct);
        };
    }

    /**
     * A sliced variant of {@link AshPostingsVisitor} for flushed sliced segments ({@code numSlices == 0}).
     * <p>
     * In the flush case the writer omits per-block doc IDs (vectors are in ordinal order), so the
     * on-disk format for each block is just {@code [packed_codes][corrections]}. This visitor translates
     * vector ordinals to doc IDs via {@link KnnVectorValues#ordToDoc} and restricts scoring to the
     * {@code [startDocId, endDocId)} range that corresponds to the target slice.
     * <p>
     * This mirrors the approach used by the BBQ equivalent ({@code SlicedMemorySegmentPostingsVisitor}):
     * the block-skip optimization in {@link #resetPostingsScorer} computes the ordinal range from the
     * doc range and skips the {@link IndexInput} past irrelevant blocks.
     */
    static class SlicedAshPostingsVisitor extends AshPostingsVisitor {
        private final int startDocId;
        private final int endDocId;
        private final KnnVectorValues vectorValues;

        SlicedAshPostingsVisitor(AshPostingsVisitor delegate, KnnVectorValues vectorValues, int startDocId, int endDocId) {
            super(
                delegate.query,
                delegate.similarityFunction,
                delegate.scorer,
                delegate.preparedQuery,
                delegate.indexInput,
                delegate.acceptDocs,
                delegate.packedCodeBytes,
                delegate.centroidReader
            );
            this.startDocId = startDocId;
            this.endDocId = endDocId;
            this.vectorValues = vectorValues;
        }

        @Override
        public int resetPostingsScorer(PostingMetadata metadata) throws IOException {
            int totalVectors = super.resetPostingsScorer(metadata);
            // The docEncoding byte is consumed by super.resetPostingsScorer() but is unused
            // in the sliced path since no doc IDs are stored on disk.
            SlicedBlockRange range = SlicedBlockRange.compute(vectorValues, startDocId, endDocId, totalVectors, BULK_SIZE, bytesPerVector);
            this.vectors = range.vectors();
            docBase = range.docBase();
            indexInput.skipBytes(range.skipBytes());
            return this.vectors;
        }

        @Override
        protected int readDocsToScore(int count) {
            return readSlicedDocsToScore(count, vectorValues, startDocId, endDocId);
        }
    }
}
