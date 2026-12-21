/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.packed.PackedInts;
import org.apache.lucene.util.packed.PackedLongValues;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidSupplier;
import org.elasticsearch.index.codec.vectors.diskbbq.ClusterAssignmentBuilder;
import org.elasticsearch.index.codec.vectors.diskbbq.DocIdsWriter;
import org.elasticsearch.index.codec.vectors.diskbbq.IntSorter;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.codec.vectors.diskbbq.OverspillAssignments;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.Closeable;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

import static org.elasticsearch.simdvec.ES940OSQVectorsScorer.BULK_SIZE;

/**
 * Builds and writes ASH-encoded posting lists for IVF segments.
 * <p>
 * This class encapsulates the full ASH write pipeline:
 * <ol>
 *   <li>Collect vectors from the segment</li>
 *   <li>Train the projection matrix W via the ASH optimization procedure</li>
 *   <li>Encode all vectors (project, center, scalar-quantize)</li>
 *   <li>Write posting lists grouped by IVF cluster assignment</li>
 * </ol>
 * <p>
 * The trained {@link AshProjectionMatrix} is retained after writing so the caller can
 * serialize it in the preconditioner slot of the segment file.
 */
public class AshPostingsListWriter {

    private static final Logger logger = LogManager.getLogger(AshPostingsListWriter.class);

    /**
     * The fraction of the energy a W retained of its own training sample ({@link AshProjectionMatrix#retainedEnergy}) that
     * it may fall short by on a segment's vectors and still be used for the segment, by a flush or a merge.
     */
    static final double RETAINED_ENERGY_TOLERANCE = 0.05;

    /**
     * Most multiplications by the second-moment matrix to run when warm-starting W from an inherited
     * projection matrix at merge time. Far fewer than learning W from a random starting basis may need,
     * since the inherited matrix is already a good starting subspace.
     */
    static final int WARM_START_REFINE_ITERATIONS = 2;
    /**
     * Training benefits from a relatively large bulk size, due to the training being represented as a matrix
     * Performing a single large multiplication at once is generally better than several smaller multiplications,
     * especially if the matrices are large - then the data needs to be read from RAM less often
     */
    private static final int ENCODE_SIZE = BULK_SIZE * 4;

    private AshProjectionMatrix ashProjectionMatrix;

    /**
     * Returns the projection matrix trained during the most recent
     * {@link #buildAndWrite} call, or null if not yet called.
     */
    public AshProjectionMatrix getAshProjectionMatrix() {
        return ashProjectionMatrix;
    }

    /**
     * Where the projection matrix of the segment being written comes from:
     * <ul>
     *     <li>trained from the segment's vectors;</li>
     *     <li>at flush, trained, after depositing the segment's training sample with the shard's;</li>
     *     <li>the matrix the shard's segments share;</li>
     *     <li>at merge, the matrix of an input segment, reused as-is;</li>
     *     <li>at merge, the matrix of an input segment, warm-started from.</li>
     * </ul>
     * A matrix passed in must project the field's dimensions to the configured projected dimensions.
     */
    public sealed interface ProjectionSource {
        /**
         * The pre-existing matrix from a previous source.
         */
        Optional<AshProjectionMatrix> existingMatrix();

        /** Train W from the segment's vectors. */
        record Train() implements ProjectionSource {
            @Override
            public Optional<AshProjectionMatrix> existingMatrix() {
                return Optional.empty();
            }
        }

        /**
         * Contribute the segment's training sample to the shard's while training W, see
         * {@link AsymmetricHashingQuantizer#trainAccumulating}. For flushes only: depositing reads the vectors under the
         * accumulator's lock, which is cheap only while they are on-heap, and merges read them off disk.
         */
        record Accumulate(SecondMomentAccumulator accumulator) implements ProjectionSource {
            public Accumulate {
                Objects.requireNonNull(accumulator);
            }

            @Override
            public Optional<AshProjectionMatrix> existingMatrix() {
                return Optional.empty();
            }
        }

        /** Use the shard's shared matrix if it fits, see {@link AsymmetricHashingQuantizer#useSharedIfFits}. */
        record Shared(AshProjectionMatrix matrix) implements ProjectionSource {
            public Shared {
                Objects.requireNonNull(matrix);
            }

            @Override
            public Optional<AshProjectionMatrix> existingMatrix() {
                return Optional.of(matrix);
            }
        }

        /** Keep an input segment's matrix if it fits, see {@link AsymmetricHashingQuantizer#reuseIfFits}. */
        record ReuseIfFits(AshProjectionMatrix matrix) implements ProjectionSource {
            public ReuseIfFits {
                Objects.requireNonNull(matrix);
            }

            @Override
            public Optional<AshProjectionMatrix> existingMatrix() {
                return Optional.of(matrix);
            }
        }

        /** Refine an input segment's learned matrix into a new one by a warm start against the segment's vectors. */
        record WarmStart(AshProjectionMatrix matrix) implements ProjectionSource {
            public WarmStart {
                Objects.requireNonNull(matrix);
            }

            @Override
            public Optional<AshProjectionMatrix> existingMatrix() {
                return Optional.of(matrix);
            }
        }
    }

    /**
     * Result of writing posting lists: per-cluster offsets and lengths into the postings file.
     */
    public record PostingsOffsetAndLength(PackedLongValues offsets, PackedLongValues lengths) {}

    /**
     * Trains ASH, encodes vectors, and writes posting lists to the given output.
     *
     * @param skipDocIds when {@code true}, per-block doc IDs are not written into the posting lists.
     *        Used for sliced flush segments where vectors are in ordinal order and the reader
     *        translates ordinals to doc IDs via {@code KnnVectorValues.ordToDoc()}.
     * @param projectionSource where W comes from; a matrix passed in must project {@code originalDim} to the configured
     *        projected dimensions.
     * @param trainingFactor the size of the sample W is learned from, as a multiple of the vector dimension.
     * @param breaker the breaker that checking or learning W reserves its working memory on. If it refuses, the segment is
     *        written with the matrix of {@code projectionSource} unchanged, or with the seeded projection if W was to be
     *        trained, so a flush or merge under memory pressure completes with a W that needs no memory to get.
     * @param mergedSegment the segment a merge writes, whose directory holds the encoded vectors; {@code null} on flush.
     */
    public PostingsOffsetAndLength buildAndWrite(
        FieldInfo fieldInfo,
        CentroidSupplier centroidSupplier,
        FloatVectorValues floatVectorValues,
        IndexOutput postingsOutput,
        long fileOffset,
        int[] assignments,
        OverspillAssignments overspillAssignments,
        IvfSegmentConfig.AshConfig ashConfig,
        TaskExecutor quantizerExec,
        VectorSimilarityFunction similarityFunction,
        boolean skipDocIds,
        ProjectionSource projectionSource,
        int trainingFactor,
        CircuitBreaker breaker,
        @Nullable SegmentInfo mergedSegment
    ) throws IOException {
        int nVectors = assignments.length;
        int originalDim = fieldInfo.getVectorDimension();
        int nClusters = centroidSupplier.size();

        // Vector access for training and encoding. Read directly from the supplied vectors by
        // ordinal rather than cloning the whole corpus on-heap:
        // - flush: the vectors are already resident on-heap in the flat-vector writer's buffer.
        // - merge: the vectors are backed by an off-heap temp file (streamed via seek+readFloats).
        // The encode loop and training both consume each vector before requesting the next ordinal,
        // so a provider that returns a shared/reused buffer (the merge case) is safe.
        final CheckedIntFunction<float[], IOException> vectors = floatVectorValues::vectorValue;

        AsymmetricHashingQuantizer ashQuantizer = AsymmetricHashingQuantizer.of(ashConfig, trainingFactor, quantizerExec, breaker);

        int nDims = ashQuantizer.nDims(originalDim);

        // Projection matrix selection:
        // - the shard's shared W: keep it unchanged, with its id, if it fits and the segment is large enough to learn W from.
        // - flush without a shared W: deposit its training sample with the shard's other flushes', then train as below.
        // - merge with a W to reuse: keep it unchanged, with its id, if it fits the merged vectors.
        // - merge with a W to warm-start from: run a couple of steps of subspace iteration against the merged set's
        // second-moment matrix, then apply a new rotation.
        // - otherwise: train W from scratch: the PCA subspace of the training sample, then a rotation (random, unless
        // Procrustes iterations are configured); or, for a segment too small to learn from or a field without
        // dimensionality reduction, the seeded projection.
        CheckedIntFunction<float[], IOException> centroidGetter = i -> centroidSupplier.centroid(assignments[i]);
        AsymmetricHashingQuantizer.TrainedProjection trained;
        try {
            trained = trainProjection(ashQuantizer, projectionSource, vectors, nVectors, originalDim, centroidGetter);
        } catch (CircuitBreakingException e) {
            // Nothing is allocated or written before the reservation that throws, so the segment can be written as if the
            // projection had been chosen without training
            Optional<AshProjectionMatrix> fallback = projectionSource.existingMatrix();
            if (fallback.isPresent()) {
                logger.info(
                    "ASH projection training for field [{}] refused by circuit breaker [{}], using existing projection [{}]",
                    fieldInfo.name,
                    breaker.getName(),
                    fallback.get().id()
                );
                trained = AsymmetricHashingQuantizer.unchangedProjection(fallback.get());
            } else {
                logger.info(
                    "ASH projection training for field [{}] refused by circuit breaker [{}], using random projection",
                    fieldInfo.name,
                    breaker.getName()
                );
                trained = ashQuantizer.seededProjection(originalDim, nDims);
            }
        }

        // Store the projection matrix for later serialization. The quantizer reports whether W may be inherited or
        // warm-started at merge; the seeded projection, used by segments too small to learn from and by full-dimension
        // rotations, is not.
        this.ashProjectionMatrix = trained.matrix();

        // Build cluster-to-vector mappings, counting primary + SOAR overspill assignments
        ClusterAssignmentBuilder clusterAssignments = ClusterAssignmentBuilder.build(assignments, overspillAssignments, nClusters);

        return writePostingLists(
            vectors,
            ashQuantizer,
            trained.w(),
            trained.wT(),
            originalDim,
            centroidSupplier,
            floatVectorValues,
            clusterAssignments.assignmentsByCluster(),
            clusterAssignments.maxPostingListSize(),
            postingsOutput,
            fileOffset,
            ashConfig,
            similarityFunction,
            skipDocIds,
            assignments,
            overspillAssignments,
            mergedSegment
        );
    }

    private static AsymmetricHashingQuantizer.TrainedProjection trainProjection(
        AsymmetricHashingQuantizer ashQuantizer,
        ProjectionSource projectionSource,
        CheckedIntFunction<float[], IOException> vectors,
        int nVectors,
        int originalDim,
        CheckedIntFunction<float[], IOException> centroidGetter
    ) throws IOException {
        return switch (projectionSource) {
            case ProjectionSource.Train() -> ashQuantizer.train(vectors, nVectors, originalDim, centroidGetter);
            case ProjectionSource.Accumulate(SecondMomentAccumulator accumulator) -> ashQuantizer.trainAccumulating(
                accumulator,
                vectors,
                nVectors,
                originalDim,
                centroidGetter
            );
            // useSharedIfFits, reuseIfFits and trainWarmStart check the matrix's shape themselves
            case ProjectionSource.Shared(AshProjectionMatrix matrix) -> ashQuantizer.useSharedIfFits(
                vectors,
                nVectors,
                originalDim,
                centroidGetter,
                matrix,
                RETAINED_ENERGY_TOLERANCE
            );
            case ProjectionSource.ReuseIfFits(AshProjectionMatrix matrix) -> ashQuantizer.reuseIfFits(
                vectors,
                nVectors,
                originalDim,
                centroidGetter,
                matrix,
                RETAINED_ENERGY_TOLERANCE
            );
            case ProjectionSource.WarmStart(AshProjectionMatrix matrix) -> ashQuantizer.trainWarmStart(
                vectors,
                nVectors,
                originalDim,
                centroidGetter,
                matrix,
                WARM_START_REFINE_ITERATIONS
            );
        };
    }

    /**
     * Writes ASH-encoded posting lists for all clusters.
     */
    private PostingsOffsetAndLength writePostingLists(
        CheckedIntFunction<float[], IOException> vectors,
        AsymmetricHashingQuantizer ashQuantizer,
        float[] w,
        float[] wT,
        int originalDim,
        CentroidSupplier centroidSupplier,
        FloatVectorValues floatVectorValues,
        int[][] assignmentsByCluster,
        int maxPostingListSize,
        IndexOutput postingsOutput,
        long fileOffset,
        IvfSegmentConfig.AshConfig ashConfig,
        VectorSimilarityFunction similarityFunction,
        boolean skipDocIds,
        int[] assignments,
        OverspillAssignments overspillAssignments,
        @Nullable SegmentInfo mergedSegment
    ) throws IOException {
        int nClusters = assignmentsByCluster.length;
        int nDims = w.length / originalDim;
        final PackedLongValues.Builder offsets = PackedLongValues.monotonicBuilder(PackedInts.COMPACT);
        final PackedLongValues.Builder lengths = PackedLongValues.monotonicBuilder(PackedInts.COMPACT);
        final int bitsPerDim = ashConfig.bitsPerDim();
        // codes are packed from the unsigned levels of a whole block, in the layout of their bits
        final AshCodeLayout layout = AshCodeLayout.forBits(bitsPerDim);
        final int packedCodeBytes = layout.codeBytes(nDims);
        final float centerOffset = ((1 << bitsPerDim) - 1) / 2.0f;
        final int[] docIds = new int[maxPostingListSize];
        final int[] docDeltas = new int[maxPostingListSize];
        final int[] clusterOrds = new int[maxPostingListSize];
        // Pre-allocated bulk block buffers.
        // Codes are written contiguously, then corrections in SoA layout per field.
        final byte[] blockCodesBuf = new byte[BULK_SIZE * packedCodeBytes];
        // the unsigned levels of a block, which are packed once the block is complete
        final byte[] blockLevels = new byte[BULK_SIZE * nDims];
        final boolean isEuclidean = similarityFunction == VectorSimilarityFunction.EUCLIDEAN;
        final Chunk chunk = new Chunk(nDims);
        DocIdsWriter idsWriter = new DocIdsWriter();

        // Encodes a whole block in one matrix multiply, so W is read once per block rather than once
        // per vector. Created here and reused for every posting list, since W does not change.
        try (
            AsymmetricHashingQuantizer.BlockEncoder encoder = ashQuantizer.newBlockEncoder(w, originalDim, ENCODE_SIZE);
            EncodedVectors encoded = mergedSegment == null
                ? null
                : EncodedVectors.write(
                    mergedSegment,
                    vectors,
                    centroidSupplier,
                    assignments,
                    overspillAssignments,
                    encoder,
                    nDims,
                    centerOffset,
                    isEuclidean
                )
        ) {
            for (int c = 0; c < nClusters; c++) {
                float[] centroid = centroidSupplier.centroid(c);
                // Precompute centroid projection + norm once per posting list
                AsymmetricHashingQuantizer.VectorAndNorm precomputed = AsymmetricHashingQuantizer.precomputeCentroid(centroid, wT);
                int[] cluster = assignmentsByCluster[c];
                long offset = postingsOutput.alignFilePointer(Float.BYTES) - fileOffset;
                offsets.add(offset);
                // Header: size, centroid ordinal, centroid norm squared
                int size = cluster.length;
                postingsOutput.writeVInt(size);
                postingsOutput.writeVInt(c);
                float centroidNormSq = isEuclidean ? ESVectorUtil.dotProduct(centroid, centroid) : 0f;
                postingsOutput.writeInt(Float.floatToIntBits(centroidNormSq));

                // Sort by docId
                for (int j = 0; j < size; j++) {
                    docIds[j] = floatVectorValues.ordToDoc(cluster[j]);
                    clusterOrds[j] = j;
                }
                new IntSorter(clusterOrds, i -> docIds[i]).sort(0, size);
                for (int j = 0; j < size; j++) {
                    docDeltas[j] = j == 0 ? docIds[clusterOrds[j]] : docIds[clusterOrds[j]] - docIds[clusterOrds[j - 1]];
                }

                byte encoding = idsWriter.calculateBlockEncoding(i -> docDeltas[i], size, BULK_SIZE);
                // The encoding byte is always written for header consistency, even when skipDocIds is true.
                // In the sliced flush path the reader consumes it in resetPostingsScorer but never uses it.
                postingsOutput.writeByte(encoding);

                // Write vectors in bulk blocks:
                // [docIds][packed_codes × blockSize]
                // [scales × blockSize][offsets × blockSize]
                // [vecCentroidDots × blockSize][vecCentroidSqDists × blockSize] (EUCLIDEAN only)
                // When skipDocIds is true (sliced flush), doc IDs are omitted -- the reader uses ordToDoc().
                int written = 0;
                int encodeOffset = ENCODE_SIZE;
                while (written < size) {

                    if (encodeOffset == ENCODE_SIZE) {
                        int count = Math.min(ENCODE_SIZE, size - written);
                        if (encoded != null) {
                            for (int j = 0; j < count; j++) {
                                encoded.read(cluster[clusterOrds[written + j]], c, precomputed, chunk, j);
                            }
                        } else {
                            // encode the next encoder block, then project and quantize it in one go.
                            // Providers may return a shared/live buffer, so everything that needs the original vector is read
                            // here, before the next ordinal is requested
                            encoder.reset();
                            for (int j = 0; j < count; j++) {
                                int vectorOrd = cluster[clusterOrds[written + j]];
                                float[] vec = vectors.apply(vectorOrd);
                                encoder.add(vec, centroid);
                                if (isEuclidean) {
                                    chunk.vecCentroidSqDists[j] = ESVectorUtil.squareDistance(vec, centroid);
                                }
                            }
                            encoder.encode(precomputed);
                            for (int j = 0; j < count; j++) {
                                toLevels(encoder.code(j), centerOffset, chunk.levels, j * nDims);
                                chunk.scales[j] = encoder.scale(j);
                                chunk.offsets[j] = encoder.offset(j);
                                chunk.vecCentroidDots[j] = encoder.vecCentroidDot(j);
                            }
                        }
                        encodeOffset = 0;
                    }

                    int blockSize = Math.min(BULK_SIZE, size - written);
                    if (skipDocIds == false) {
                        int blockStart = written;
                        idsWriter.writeDocIds(d -> docDeltas[blockStart + d], blockSize, encoding, postingsOutput);
                    }

                    System.arraycopy(chunk.levels, encodeOffset * nDims, blockLevels, 0, blockSize * nDims);
                    layout.packBlock(blockLevels, blockSize, nDims, blockCodesBuf);
                    postingsOutput.writeBytes(blockCodesBuf, 0, blockSize * packedCodeBytes);
                    // Corrections are little-endian floats in SoA order: [scales][offsets], then for EUCLIDEAN
                    // [vecCentroidDots][vecCentroidSqDists], ⟨μ*,x⟩ and ‖x-μ*‖² from the original float vectors
                    for (int j = 0; j < blockSize; j++) {
                        postingsOutput.writeInt(Float.floatToIntBits(chunk.scales[encodeOffset + j]));
                    }
                    for (int j = 0; j < blockSize; j++) {
                        postingsOutput.writeInt(Float.floatToIntBits(chunk.offsets[encodeOffset + j]));
                    }
                    if (isEuclidean) {
                        for (int j = 0; j < blockSize; j++) {
                            postingsOutput.writeInt(Float.floatToIntBits(chunk.vecCentroidDots[encodeOffset + j]));
                        }
                        for (int j = 0; j < blockSize; j++) {
                            postingsOutput.writeInt(Float.floatToIntBits(chunk.vecCentroidSqDists[encodeOffset + j]));
                        }
                    }
                    written += blockSize;
                    encodeOffset += blockSize;
                }
                lengths.add(postingsOutput.getFilePointer() - fileOffset - offset);
            }
        }

        if (logger.isDebugEnabled()) {
            printClusterQualityStatistics(assignmentsByCluster);
        }

        return new PostingsOffsetAndLength(offsets.build(), lengths.build());
    }

    /** Writes the unsigned levels of a centered code. */
    private static void toLevels(float[] code, float centerOffset, byte[] levels, int offset) {
        for (int d = 0; d < code.length; d++) {
            levels[offset + d] = (byte) Math.round(code[d] + centerOffset);
        }
    }

    /** The encodings of up to {@link #ENCODE_SIZE} vectors of a posting list. */
    private static final class Chunk {
        final byte[] levels;
        final float[] scales = new float[ENCODE_SIZE];
        final float[] offsets = new float[ENCODE_SIZE];
        final float[] vecCentroidDots = new float[ENCODE_SIZE];
        final float[] vecCentroidSqDists = new float[ENCODE_SIZE];

        Chunk(int nDims) {
            this.levels = new byte[ENCODE_SIZE * nDims];
        }
    }

    /**
     * The vectors of a merge encoded in ordinal order into a temp file: the levels, the scale, ⟨x, μ⟩ and, for EUCLIDEAN,
     * ‖x - μ‖² for each centroid a vector is assigned to, the primary one first.
     */
    private static final class EncodedVectors implements Closeable {
        private final Directory dir;
        private final String tempName;
        private final IndexInput input;
        private final PackedLongValues vectorCentroidOffsets;
        private final int[] assignments;
        private final OverspillAssignments overspillAssignments;
        private final int nDims;
        private final int recordBytes;
        private final float centerOffset;
        private final boolean isEuclidean;
        private final float[] code;

        private EncodedVectors(
            Directory dir,
            String tempName,
            PackedLongValues vectorCentroidOffsets,
            int[] assignments,
            OverspillAssignments overspillAssignments,
            int nDims,
            float centerOffset,
            boolean isEuclidean
        ) throws IOException {
            this.dir = dir;
            this.tempName = tempName;
            this.vectorCentroidOffsets = vectorCentroidOffsets;
            this.assignments = assignments;
            this.overspillAssignments = overspillAssignments;
            this.nDims = nDims;
            this.recordBytes = recordBytes(nDims, isEuclidean);
            this.centerOffset = centerOffset;
            this.isEuclidean = isEuclidean;
            this.code = new float[nDims];
            this.input = dir.openInput(tempName, IOContext.DEFAULT);
        }

        private static int recordBytes(int nDims, boolean isEuclidean) {
            return nDims + (isEuclidean ? 3 : 2) * Float.BYTES;
        }

        @SuppressForbidden(reason = "require usage of Lucene's IOUtils#deleteFilesIgnoringExceptions(...)")
        static EncodedVectors write(
            SegmentInfo segment,
            CheckedIntFunction<float[], IOException> vectors,
            CentroidSupplier centroidSupplier,
            int[] assignments,
            OverspillAssignments overspillAssignments,
            AsymmetricHashingQuantizer.BlockEncoder encoder,
            int nDims,
            float centerOffset,
            boolean isEuclidean
        ) throws IOException {
            String tempName = null;
            boolean success = false;
            try {
                PackedLongValues.Builder vectorCentroidOffsets = PackedLongValues.monotonicBuilder(PackedInts.COMPACT);
                try (IndexOutput out = segment.dir.createTempOutput(segment.name, "qvec_", IOContext.DEFAULT)) {
                    tempName = out.getName();
                    Appender appender = new Appender(encoder, out, nDims, centerOffset, isEuclidean);
                    long records = 0;
                    for (int ord = 0; ord < assignments.length; ord++) {
                        // record where this vector's centroid data starts
                        vectorCentroidOffsets.add(records * recordBytes(nDims, isEuclidean));
                        float[] vector = vectors.apply(ord);
                        appender.append(vector, centroidSupplier.centroid(assignments[ord]));
                        records++;
                        // the overspill assignments immediately afterwards
                        for (var it = overspillAssignments.getAssignmentsFor(ord); it.hasNext(); records++) {
                            appender.append(vector, centroidSupplier.centroid(it.nextInt()));
                        }
                    }
                    appender.flush();
                }
                var encoded = new EncodedVectors(
                    segment.dir,
                    tempName,
                    vectorCentroidOffsets.build(),
                    assignments,
                    overspillAssignments,
                    nDims,
                    centerOffset,
                    isEuclidean
                );
                success = true;
                return encoded;
            } finally {
                if (success == false && tempName != null) {
                    org.apache.lucene.util.IOUtils.deleteFilesIgnoringExceptions(segment.dir, tempName);
                }
            }
        }

        /** Encodes vectors a block at a time and appends their records. */
        private static final class Appender {
            private final AsymmetricHashingQuantizer.BlockEncoder encoder;
            private final IndexOutput out;
            private final float centerOffset;
            private final boolean isEuclidean;
            private final byte[] levels;
            private final float[] vecCentroidSqDists = new float[ENCODE_SIZE];

            Appender(AsymmetricHashingQuantizer.BlockEncoder encoder, IndexOutput out, int nDims, float centerOffset, boolean isEuclidean) {
                this.encoder = encoder;
                this.out = out;
                this.centerOffset = centerOffset;
                this.isEuclidean = isEuclidean;
                this.levels = new byte[nDims];
                encoder.reset();
            }

            void append(float[] vector, float[] centroid) throws IOException {
                if (encoder.size() == ENCODE_SIZE) {
                    flush();
                }
                if (isEuclidean) {
                    vecCentroidSqDists[encoder.size()] = ESVectorUtil.squareDistance(vector, centroid);
                }
                encoder.add(vector, centroid);
            }

            void flush() throws IOException {
                if (encoder.size() == 0) {
                    return;
                }
                encoder.encode();
                for (int j = 0; j < encoder.size(); j++) {
                    toLevels(encoder.code(j), centerOffset, levels, 0);
                    out.writeBytes(levels, levels.length);
                    out.writeInt(Float.floatToIntBits(encoder.scale(j)));
                    out.writeInt(Float.floatToIntBits(encoder.vecCentroidDot(j)));
                    if (isEuclidean) {
                        out.writeInt(Float.floatToIntBits(vecCentroidSqDists[j]));
                    }
                }
                encoder.reset();
            }
        }

        /** Reads the encoding of vector {@code ord} against centroid {@code c} into row {@code row} of the chunk. */
        void read(int ord, int c, AsymmetricHashingQuantizer.VectorAndNorm precomputed, Chunk chunk, int row) throws IOException {
            int overspillIdx = 0;
            if (assignments[ord] != c) {
                overspillIdx = 1;
                for (var it = overspillAssignments.getAssignmentsFor(ord); it.nextInt() != c; overspillIdx++) {
                    assert it.hasNext() : "vector [" + ord + "] is not assigned to centroid [" + c + "]";
                }
            }
            input.seek(vectorCentroidOffsets.get(ord) + (long) overspillIdx * recordBytes);
            input.readBytes(chunk.levels, row * nDims, nDims);
            float scale = Float.intBitsToFloat(input.readInt());
            float vecCentroidDot = Float.intBitsToFloat(input.readInt());
            for (int d = 0; d < nDims; d++) {
                code[d] = Byte.toUnsignedInt(chunk.levels[row * nDims + d]) - centerOffset;
            }
            chunk.scales[row] = scale;
            chunk.vecCentroidDots[row] = vecCentroidDot;
            chunk.vecCentroidSqDists[row] = isEuclidean ? Float.intBitsToFloat(input.readInt()) : 0f;
            // the offset needs the projected centroid of the posting list
            chunk.offsets[row] = AsymmetricHashingQuantizer.computeOffset(vecCentroidDot, scale, code, precomputed);
        }

        @Override
        @SuppressForbidden(reason = "require usage of Lucene's IOUtils#deleteFilesIgnoringExceptions(...)")
        public void close() throws IOException {
            try {
                input.close();
            } finally {
                org.apache.lucene.util.IOUtils.deleteFilesIgnoringExceptions(dir, tempName);
            }
        }
    }

    private static void printClusterQualityStatistics(int[][] clusters) {
        float min = Float.MAX_VALUE;
        float max = Float.MIN_VALUE;
        float mean = 0;
        float m2 = 0;
        int count = 0;
        for (int[] cluster : clusters) {
            count += 1;
            float delta = cluster.length - mean;
            mean += delta / count;
            m2 += delta * (cluster.length - mean);
            min = Math.min(min, cluster.length);
            max = Math.max(max, cluster.length);
        }
        float variance = m2 / (clusters.length - 1);
        logger.debug(
            "Centroid count: {} min: {} max: {} mean: {} stdDev: {} variance: {}",
            clusters.length,
            min,
            max,
            mean,
            Math.sqrt(variance),
            variance
        );
    }
}
