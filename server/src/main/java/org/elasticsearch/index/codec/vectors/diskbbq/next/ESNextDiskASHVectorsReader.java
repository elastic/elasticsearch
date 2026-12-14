/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.LongValues;
import org.apache.lucene.util.packed.DirectReader;
import org.apache.lucene.util.packed.DirectWriter;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.common.util.CachedSupplier;
import org.elasticsearch.index.codec.vectors.GenericFlatVectorReaders;
import org.elasticsearch.index.codec.vectors.ash.AshPostingsVisitor;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.ash.AshQueryProjection;
import org.elasticsearch.index.codec.vectors.cluster.ClusteringVectorValues;
import org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValues;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidIndexFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidIterator;
import org.elasticsearch.index.codec.vectors.diskbbq.FlatCentroidIndex;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.codec.vectors.diskbbq.PrefetchingCentroidIterator;
import org.elasticsearch.lucene.store.MemorySegmentAccessInputAccess;
import org.elasticsearch.search.vectors.ESAcceptDocs;
import org.elasticsearch.search.vectors.QueryTransformCache;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ASH-specific implementation of {@link IVFVectorsReader}. Scores posting lists using
 * {@link AshPostingsVisitor} with a precomputed projection matrix ({@link AshProjectionMatrix}).
 */
public class ESNextDiskASHVectorsReader extends IVFVectorsReader<ESNextDiskASHVectorsReader.ASHFieldEntry> {

    /*
     * The int8 W^T that queries use, by field; merges read the float W^T from the segment when they need it.
     * Concurrency: filled lazily by the first search of each field, from any search thread. The map holds a CachedSupplier
     * per field, which reads (or, for a seeded projection, generates) the field's projection once, outside the map's lock:
     * other first searches of the same field wait for it, those of other fields do not. A failed read is retried.
     * Liveness: held for as long as this reader, and its merge instances, which share the map, are open, and released with
     * the segment. It holds one projection per ASH field. A seeded projection is shared through SeededProjections, whose
     * cache holds it weakly, so the readers that use it are what keep it in memory.
     */
    private final ConcurrentHashMap<String, CachedSupplier<AshQueryProjection>> queryProjections;

    private final int queryBitsPerDim;

    /**
     * @param ashConfigResolver the format's ASH configuration, for query quantization and to offer the shard's
     *                          {@link AshProjectionRegistry} the W writers would share, see {@link #offerSharedProjections}
     */
    public ESNextDiskASHVectorsReader(
        SegmentReadState state,
        GenericFlatVectorReaders.LoadFlatVectorsReader getFormatReader,
        AshConfigResolver ashConfigResolver
    ) throws IOException {
        super(
            state,
            getFormatReader,
            ESNextDiskASHVectorsFormat.NAME,
            ESNextDiskASHVectorsFormat.CENTROID_EXTENSION,
            ESNextDiskASHVectorsFormat.CLUSTER_EXTENSION,
            ESNextDiskASHVectorsFormat.IVF_META_EXTENSION,
            ESNextDiskASHVectorsFormat.VERSION_START,
            ESNextDiskASHVectorsFormat.VERSION_CURRENT,
            ESNextDiskASHVectorsFormat.VERSION_DIRECT_IO,
            ESNextDiskASHVectorsFormat.VERSION_ON_DISK_MERGE,
            ESNextDiskASHVectorsFormat.DYNAMIC_VISIT_RATIO
        );
        this.queryProjections = new ConcurrentHashMap<>();
        this.queryBitsPerDim = ashConfigResolver.queryBitsPerDim();
        offerSharedProjections(state, ashConfigResolver);
    }

    /**
     * Offers the shard's {@link AshProjectionRegistry} the W of each field that a writer of the field would share, so that
     * after the shard opens again, as after a restart or relocation, its flushes and merges share the W of its segments
     * rather than learn their own until a merge reuses one. Reads only the W's header, and W itself only if it is offered
     * to a field that has no shared W.
     * <p>
     * Lucene builds the format that reads a segment by name, so {@code ashConfigResolver} is the format's default, which
     * derives the configuration from the dimension as the mapping does; mappings differ from it only in bits per dimension,
     * which neither W's shape nor its sample depend on. A W of another shape, as under another configuration, is not offered.
     */
    private void offerSharedProjections(SegmentReadState state, AshConfigResolver ashConfigResolver) throws IOException {
        AshProjectionRegistry registry = AshProjectionRegistry.of(state.segmentInfo.dir);
        for (FieldInfo fieldInfo : state.fieldInfos) {
            AshProjectionMatrix.Header header = getProjectionMatrixHeader(fieldInfo);
            if (header == null) {
                continue;
            }
            int originalDim = fieldInfo.getVectorDimension();
            IvfSegmentConfig.AshConfig config = ashConfigResolver.resolve(originalDim);
            int nDims = config.projectedDims(originalDim);
            // writers share W only with dimensionality reduction, and a W of another configuration's shape is not shared
            if (nDims < originalDim && header.hasShape(originalDim, nDims)) {
                registry.offerOpened(
                    fieldInfo.name,
                    header,
                    () -> getProjectionMatrix(fieldInfo),
                    ESNextDiskASHVectorsWriter.sharedSampleSize(config, originalDim)
                );
            }
        }
    }

    private ESNextDiskASHVectorsReader(ESNextDiskASHVectorsReader other, GenericFlatVectorReaders genericReaders) {
        super(other, genericReaders);
        this.queryProjections = other.queryProjections;
        this.queryBitsPerDim = other.queryBitsPerDim;
    }

    @Override
    protected ESNextDiskASHVectorsReader mergeInstance(GenericFlatVectorReaders genericReaders) {
        return new ESNextDiskASHVectorsReader(this, genericReaders);
    }

    @Override
    protected int getNumberOfVectors(ASHFieldEntry entry, KnnVectorValues values, IndexInput centroidSlice, ESAcceptDocs esAcceptDocs)
        throws IOException {
        int size = values.size();
        assert esAcceptDocs == null
            || entry.numSlices >= 0 && esAcceptDocs.sliceOrd() >= 0
            || entry.numSlices == -1 && esAcceptDocs.sliceOrd() == -1
            : "slice ordinal [" + esAcceptDocs.sliceOrd() + "] does not match segment slice layout [" + entry.numSlices + "]";
        if (entry.numSlices > 0) {
            long fp = centroidSlice.getFilePointer();
            final int bitsRequired = DirectWriter.bitsRequired(entry.maxSliceSize);
            final long sizeLookup = DirectWriter.bytesRequired(entry.numSlices, bitsRequired);
            if (esAcceptDocs != null) {
                int sliceOrd = esAcceptDocs.sliceOrd();
                assert sliceOrd < entry.numSlices : "sliceOrd out of range for centroid slices";
                final LongValues longValues = DirectReader.getInstance(centroidSlice.randomAccessSlice(fp, sizeLookup), bitsRequired);
                size = (int) longValues.get(sliceOrd);
            }
            centroidSlice.seek(fp + sizeLookup);
        }
        return size;
    }

    CentroidIterator getPostingListPrefetchIterator(CentroidIterator centroidIterator, IndexInput postingListSlice) throws IOException {
        return new PrefetchingCentroidIterator(centroidIterator, postingListSlice);
    }

    @Override
    public CentroidIterator getCentroidIterator(
        FieldInfo fieldInfo,
        int numCentroids,
        IndexInput centroids,
        QueryTarget queryTarget,
        IndexInput postingListSlice,
        AcceptDocs acceptDocs,
        float approximateCost,
        KnnVectorValues values,
        float visitRatio
    ) throws IOException {
        float[] targetQuery = switch (queryTarget) {
            case QueryTarget.FloatQuery fq -> fq.vector();
            case QueryTarget.ByteQuery bq -> {
                float[] widened = new float[bq.vector().length];
                for (int i = 0; i < bq.vector().length; i++) {
                    widened[i] = bq.vector()[i];
                }
                yield widened;
            }
        };
        ASHFieldEntry fieldEntry = fields.get(fieldInfo.number);
        var iterator = switch (fieldEntry.centroidIndexFormat()) {
            case FLAT -> new FlatCentroidIndex(
                fieldInfo,
                fieldEntry,
                numCentroids,
                centroids,
                targetQuery,
                acceptDocs,
                approximateCost,
                values,
                visitRatio,
                false // ASH only supports float centroids
            ).getIterator();
        };
        return getPostingListPrefetchIterator(iterator, postingListSlice);
    }

    @Override
    protected ASHFieldEntry doReadField(
        IndexInput input,
        String rawVectorFormat,
        boolean useDirectIOReads,
        VectorSimilarityFunction similarityFunction,
        VectorEncoding vectorEncoding,
        int numCentroids,
        long centroidOffset,
        long centroidLength,
        long postingListOffset,
        long postingListLength,
        float[] globalCentroid,
        float globalCentroidDp
    ) throws IOException {
        int bulkSize = input.readInt();
        CentroidIndexFormat centroidIndexFormat = CentroidIndexFormat.fromId(input.readInt());
        long preconditionerLength = input.readLong();
        long preconditionerOffset = -1;
        if (preconditionerLength > 0) {
            preconditionerOffset = input.readLong();
        }
        int numSlices = input.readInt();
        int maxSliceSize = 0;
        if (numSlices > 0) {
            maxSliceSize = input.readVInt();
        }
        int ashBitsPerDim = input.readVInt();
        return new ASHFieldEntry(
            rawVectorFormat,
            useDirectIOReads,
            similarityFunction,
            vectorEncoding,
            numCentroids,
            centroidOffset,
            centroidLength,
            postingListOffset,
            postingListLength,
            globalCentroid,
            globalCentroidDp,
            centroidIndexFormat,
            bulkSize,
            preconditionerOffset,
            preconditionerLength,
            numSlices,
            maxSliceSize,
            ashBitsPerDim
        );
    }

    private AshQueryProjection getQueryProjection(FieldInfo fieldInfo) throws IOException {
        try {
            return queryProjections.computeIfAbsent(fieldInfo.name, name -> CachedSupplier.wrap(() -> {
                try {
                    return AshProjectionMatrix.readQueryProjection(projectionMatrixSlice(fieldInfo));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            })).get();
        } catch (UncheckedIOException e) {
            // a Supplier cannot throw a checked exception, so unwrap the one reading the projection threw
            throw e.getCause();
        }
    }

    private IndexInput projectionMatrixSlice(FieldInfo fieldInfo) throws IOException {
        final ASHFieldEntry fieldEntry = fields.get(fieldInfo.number);
        if (fieldEntry.preconditionerLength <= 0) {
            throw new IllegalStateException("ASH segment missing projection matrix for field: " + fieldInfo.name);
        }
        IndexInput slice = ivfCentroids.slice("ash-preconditioner", fieldEntry.preconditionerOffset, fieldEntry.preconditionerLength);
        slice.seek(0);
        return slice;
    }

    /**
     * Returns the trained ASH projection matrix W for the given field, or {@code null} if this
     * segment does not have one (e.g. an empty field, or a field that was not ASH-encoded).
     * <p>
     * Used at merge time to seed the merged segment's projection matrix from an existing input
     * segment instead of re-learning W from scratch. W is a global orthonormal projection of
     * centered/normalized vectors, so it is effectively centroid-independent and can be reused
     * across a merge without re-training. The matrix is read from the segment on every call, so that open segments
     * do not keep its float W^T in memory.
     */
    final AshProjectionMatrix getProjectionMatrix(FieldInfo fieldInfo) throws IOException {
        IndexInput slice = projectionMatrixSliceIfPresent(fieldInfo);
        return slice == null ? null : AshProjectionMatrix.read(slice);
    }

    /**
     * Returns the id of the ASH projection matrix the given segment uses for {@code field}, if the field is ASH-encoded in
     * that segment. For diagnostics, such as counting how many distinct projection matrices a shard's
     * segments use, which is how many projections a search of the shard computes for its query.
     */
    public static Optional<UUID> projectionMatrixId(LeafReader leafReader, String field) throws IOException {
        if (leafReader instanceof CodecReader codecReader) {
            KnnVectorsReader vectorsReader = codecReader.getVectorReader();
            if (vectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                vectorsReader = fieldsReader.getFieldReader(field);
            }
            FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo(field);
            if (vectorsReader instanceof ESNextDiskASHVectorsReader ashReader && fieldInfo != null) {
                return Optional.ofNullable(ashReader.getProjectionMatrixHeader(fieldInfo)).map(AshProjectionMatrix.Header::id);
            }
        }
        return Optional.empty();
    }

    /**
     * Returns the {@link AshProjectionMatrix.Header} of the ASH projection matrix W for the given field, or {@code null} if
     * this segment does not have one. Reads only the header, so a merge can choose which input segment's matrix to read.
     */
    final AshProjectionMatrix.Header getProjectionMatrixHeader(FieldInfo fieldInfo) throws IOException {
        IndexInput slice = projectionMatrixSliceIfPresent(fieldInfo);
        return slice == null ? null : AshProjectionMatrix.readHeader(slice);
    }

    private IndexInput projectionMatrixSliceIfPresent(FieldInfo fieldInfo) throws IOException {
        final ASHFieldEntry fieldEntry = fields.get(fieldInfo.number);
        if (fieldEntry == null || fieldEntry.preconditionerLength <= 0) {
            return null;
        }
        return projectionMatrixSlice(fieldInfo);
    }

    /** Returns the bits per projected dimension the given field was written with in this segment, for tests. */
    int getBitsPerDimForTest(FieldInfo fieldInfo) {
        return fields.get(fieldInfo.number).ashBitsPerDim();
    }

    /** Returns the number of slices recorded for the given field in this segment, for tests. */
    int getNumSlicesForTest(FieldInfo fieldInfo) {
        return fields.get(fieldInfo.number).numSlices();
    }

    @Override
    public PostingVisitor getPostingVisitor(
        FieldInfo fieldInfo,
        KnnVectorValues values,
        IndexInput indexInput,
        QueryTarget queryTarget,
        Bits needsScoring,
        IndexInput centroidSlice,
        ESAcceptDocs acceptDocs
    ) throws IOException {
        ASHFieldEntry entry = fields.get(fieldInfo.number);
        float[] target = switch (queryTarget) {
            case QueryTarget.FloatQuery fq -> fq.vector();
            case QueryTarget.ByteQuery bq -> {
                float[] widened = new float[bq.vector().length];
                for (int i = 0; i < bq.vector().length; i++) {
                    widened[i] = bq.vector()[i];
                }
                yield widened;
            }
        };
        // ASH does not build an IVF structure for byte vectors today, so byte queries are searched over the raw vectors
        // and do not get here; should it, a widened byte query has the same values in every segment, so it can share
        // projections as a float query does
        QueryTransformCache transformCache = queryTarget.transformCache();

        var queryProjection = getQueryProjection(fieldInfo);
        int dimension = fieldInfo.getVectorDimension();
        int numCentroids = entry.numCentroids();
        // Raw float centroids are stored as the last (numCentroids * dimension * Float.BYTES) bytes
        // of the centroid file, written contiguously by FlatCentroidIndexWriter.writeCentroidData().
        long rawCentroidsOffset = centroidSlice.length() - (long) numCentroids * dimension * Float.BYTES;
        IndexInput centroidInput = centroidSlice.clone();
        float[] centroidBuf = new float[dimension];
        CheckedIntFunction<float[], IOException> centroidReader = (int ord) -> {
            centroidInput.seek(rawCentroidsOffset + (long) ord * dimension * Float.BYTES);
            centroidInput.readFloats(centroidBuf, 0, dimension);
            return centroidBuf;
        };
        // Unwrap once so the scorer and visitor share the same IndexInput object.
        // This mirrors how the BBQ MemorySegmentPostingsVisitor passes a single input
        // to both the ES940OSQVectorsScorer and the visitor's own correction reads.
        IndexInput unwrappedInput = FilterIndexInput.unwrapOnlyTest(indexInput);
        unwrappedInput = MemorySegmentAccessInputAccess.unwrap(unwrappedInput);

        if (entry.numSlices == 0) {
            // Sliced segment without per-slice centroid structure (e.g. flushed before merge).
            // Uses SlicedAshPostingsVisitor which translates ordinals to doc IDs and restricts
            // scoring to the target slice's doc range.
            int startDoc;
            int endDoc;
            if (acceptDocs == null) {
                // Plain Lucene AcceptDocs (e.g. CheckIndex) carry no slice information: search the whole segment.
                startDoc = 0;
                endDoc = values.ordToDoc(values.size() - 1) + 1;
            } else {
                // Sliced segments are only ever searched by sliced queries, which always carry a slice ordinal.
                assert acceptDocs.sliceOrd() >= 0 : "sliced segment searched without a slice ordinal";
                ESAcceptDocs.SliceAcceptDocs sliceAcceptDocs = acceptDocs.sliceAcceptDocs();
                startDoc = sliceAcceptDocs.startDoc();
                endDoc = sliceAcceptDocs.endDoc();
            }
            return AshPostingsVisitor.createSliced(
                queryProjection,
                target,
                fieldInfo.getVectorSimilarityFunction(),
                unwrappedInput,
                needsScoring,
                entry.ashBitsPerDim(),
                queryBitsPerDim,
                centroidReader,
                values,
                startDoc,
                endDoc,
                transformCache
            );
        }
        return AshPostingsVisitor.create(
            queryProjection,
            target,
            fieldInfo.getVectorSimilarityFunction(),
            unwrappedInput,
            needsScoring,
            entry.ashBitsPerDim(),
            queryBitsPerDim,
            centroidReader,
            transformCache
        );
    }

    @Override
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public CentroidData<?> readCentroidData(String fieldName) throws IOException {
        FieldInfo fieldInfo = fieldInfos.fieldInfo(fieldName);
        if (fieldInfo == null) {
            return null;
        }
        ASHFieldEntry entry = fields.get(fieldInfo.number);
        if (entry == null || entry.numCentroids() == 0) {
            return null;
        }
        int dimension = fieldInfo.getVectorDimension();
        int numCentroids = entry.numCentroids();
        final KnnVectorValues vectorValues = getFloatVectorValues(fieldInfo.name);
        int numVectors = vectorValues != null ? vectorValues.size() : 0;
        int[] clusterSizes = new int[numCentroids];

        // ASH always uses float centroids
        long rawCentroidsSize = (long) numCentroids * dimension * Float.BYTES;

        IndexInput centroidsSlice = null;
        boolean success = false;
        try (IndexInput centroidSlice = entry.centroidSlice(ivfCentroids); IndexInput postingSlice = entry.postingListSlice(ivfClusters)) {
            long[] postingOffsets = readPostingListOffsets(centroidSlice, numVectors, numCentroids, dimension, Float.BYTES);

            for (int c = 0; c < numCentroids; c++) {
                // ASH's posting list header starts with the size (see AshPostingsListWriter), unlike DiskBBQ's
                postingSlice.seek(postingOffsets[c]);
                clusterSizes[c] = postingSlice.readVInt();
            }

            long centroidsOffset = centroidSlice.length() - rawCentroidsSize;
            centroidsSlice = centroidSlice.slice("centroids-raw", centroidsOffset, rawCentroidsSize);
            ClusteringVectorValues centroids = KMeansFloatVectorValues.build(centroidsSlice, null, numCentroids, dimension);
            CentroidData data = new CentroidData(centroids, clusterSizes, entry.globalCentroid(), centroidsSlice);
            success = true;
            return data;
        } finally {
            if (success == false && centroidsSlice != null) {
                centroidsSlice.close();
            }
        }
    }

    private static long[] readPostingListOffsets(
        IndexInput centroidSlice,
        int numVectors,
        int numCentroids,
        int dimension,
        int bytesPerComponent
    ) throws IOException {
        long[] offsets = new long[numCentroids];
        int bitsRequired = DirectWriter.bitsRequired(numCentroids);
        long sizeLookup = DirectWriter.bytesRequired(numVectors, bitsRequired);
        centroidSlice.seek(sizeLookup);
        int numParents = centroidSlice.readVInt();
        long rawCentroidsSize = (long) numCentroids * dimension * bytesPerComponent;
        long offsetTableEntrySize = numParents == 0 ? 2L * Long.BYTES : 2L * Long.BYTES + Integer.BYTES;
        long offsetTableStart = centroidSlice.length() - rawCentroidsSize - offsetTableEntrySize * numCentroids;

        centroidSlice.seek(offsetTableStart);
        for (int i = 0; i < numCentroids; i++) {
            offsets[i] = centroidSlice.readLong();
            centroidSlice.readLong();
            if (numParents > 0) {
                centroidSlice.readInt();
            }
        }
        return offsets;
    }

    /**
     * Calls {@link #getPostingVisitor} directly for a named float-vector field, bypassing
     * {@link #getNumberOfVectors} and its assertion. Used in tests to exercise the
     * {@code acceptDocs} handling in the {@code numSlices == 0} branch in isolation.
     */
    // package-private for testing
    PostingVisitor getPostingVisitorForTest(String field, float[] query, ESAcceptDocs acceptDocs) throws IOException {
        FieldInfo fieldInfo = fieldInfos.fieldInfo(field);
        ASHFieldEntry entry = fields.get(fieldInfo.number);
        KnnVectorValues values = getFloatVectorValues(field);
        return getPostingVisitor(
            fieldInfo,
            values,
            entry.postingListSlice(ivfClusters.clone()),
            new QueryTarget.FloatQuery(query, QueryTransformCache.NONE),
            null,
            entry.centroidSlice(ivfCentroids.clone()),
            acceptDocs
        );
    }

    /**
     * ASH-specific field entry. Extends {@link FieldEntry} with the ASH bits-per-dimension
     * configuration used for document vector encoding.
     */
    public static class ASHFieldEntry extends FieldEntry {
        private final CentroidIndexFormat centroidIndexFormat;
        final long preconditionerOffset;
        final long preconditionerLength;
        final int numSlices;
        final int maxSliceSize;
        private final int ashBitsPerDim;

        ASHFieldEntry(
            String rawVectorFormat,
            boolean doDirectIOReads,
            VectorSimilarityFunction similarityFunction,
            VectorEncoding vectorEncoding,
            int numCentroids,
            long centroidOffset,
            long centroidLength,
            long postingListOffset,
            long postingListLength,
            float[] globalCentroid,
            float globalCentroidDp,
            CentroidIndexFormat centroidIndexFormat,
            int bulkSize,
            long preconditionerOffset,
            long preconditionerLength,
            int numSlices,
            int maxSliceSize,
            int ashBitsPerDim
        ) {
            super(
                rawVectorFormat,
                doDirectIOReads,
                similarityFunction,
                vectorEncoding,
                numCentroids,
                centroidOffset,
                centroidLength,
                postingListOffset,
                postingListLength,
                globalCentroid,
                globalCentroidDp,
                bulkSize
            );
            this.centroidIndexFormat = centroidIndexFormat;
            this.preconditionerOffset = preconditionerOffset;
            this.preconditionerLength = preconditionerLength;
            this.numSlices = numSlices;
            this.maxSliceSize = maxSliceSize;
            this.ashBitsPerDim = ashBitsPerDim;
        }

        public CentroidIndexFormat centroidIndexFormat() {
            return centroidIndexFormat;
        }

        public long preconditionerOffset() {
            return preconditionerOffset;
        }

        public long preconditionerLength() {
            return preconditionerLength;
        }

        public int ashBitsPerDim() {
            return ashBitsPerDim;
        }

        @Override
        public int numSlices() {
            return numSlices;
        }
    }
}
