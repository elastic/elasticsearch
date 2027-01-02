/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.hnsw.FlatVectorsReader;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.packed.DirectWriter;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.codec.vectors.GenericFlatVectorReaders;
import org.elasticsearch.index.codec.vectors.OptimizedScalarQuantizer;
import org.elasticsearch.index.codec.vectors.cluster.ClusteringFloatVectorValues;
import org.elasticsearch.index.codec.vectors.cluster.ClusteringVectorValues;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFSegmentScan.SegmentSearchPlan;
import org.elasticsearch.search.vectors.ESAcceptDocs;
import org.elasticsearch.search.vectors.IVFKnnSearchStrategy;
import org.elasticsearch.search.vectors.QueryTransformCache;
import org.elasticsearch.simdvec.ScoringQuery;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.SIMILARITY_FUNCTIONS;

/**
 * Reader for IVF vectors. This reader is used to read the IVF vectors from the index.
 */
public abstract class IVFVectorsReader<E extends IVFVectorsReader.FieldEntry> extends KnnVectorsReader {

    /**
     * Sealed query target for IVF search dispatch. Allows the search path to handle
     * both float and byte queries through pattern matching.
     */
    public sealed interface QueryTarget {
        int dimension();

        /**
         * Transformations of the query vector shared with the other leaves of the same query, or
         * {@link QueryTransformCache#NONE} if there are none to share.
         */
        QueryTransformCache transformCache();

        /** A byte vector query target. */
        record ByteQuery(byte[] vector, QueryTransformCache transformCache) implements QueryTarget {
            public int dimension() {
                return vector.length;
            }
        }

        /** A float vector query target. */
        record FloatQuery(float[] vector, QueryTransformCache transformCache) implements QueryTarget {
            public int dimension() {
                return vector.length;
            }
        }
    }

    // Two-Signal Model constants for dynamic visit ratio computation.
    // Computes a visit ratio from the num_candidates/k ratio signal.
    private static final double V_MIN = 0.003;
    private static final double V_MAX = 0.04;
    private static final double LOG1P_R_MAX = Math.log1p(10.0);
    private static final double LOG1P_K_MAX = Math.log1p(10_000.0);
    private static final double RATIO_WEIGHT = 0.85;
    private static final double K_WEIGHT = 0.15;

    // Segment-size cap constants.
    // Empirical power-law curve calibrated on GIST-1M, Wiki-Cohere-1M, and MSMarco-130M datasets.
    // Caps the visit ratio for large segments where fewer clusters need visiting to achieve the target recall.
    // Produces ~10% cap for small segments (100K), ~4.5% at 1M, and ~2-3% for large segments (5-10M).
    private static final double CAP_COEFFICIENT = 0.045;
    private static final int CAP_REF_SIZE = 1_000_000;
    private static final double CAP_EXPONENT = 0.35;
    static final float DEFAULT_TARGET_RECALL = 0.9f;

    // Small-segment boost constants.
    // Amplifies the dynamic visit ratio for segments below BOOST_REF_SIZE where IVF clusters are less
    // well-formed and the base formula under-provisions. Calibrated on cross-validation across
    // Wiki-Cohere, GIST-1M, and Quora-E5 datasets; validated on held-out GloVe-200.
    private static final int BOOST_REF_SIZE = 500_000;
    private static final double BOOST_EXPONENT = 0.30;
    private static final int BOOST_K_REF = 10;
    private static final double BOOST_K_EXPONENT = 0.10;
    /**
     * the {@code versionOnDiskMerge} of a codec whose meta never records {@code on_disk_merge}; negative, so a bare
     * {@code versionMeta >= versionOnDiskMerge} is always true and every use site must check {@code >= 0} first
     */
    protected static final int NO_ON_DISK_MERGE_IN_META = -1;

    protected final IndexInput ivfCentroids, ivfClusters;
    private final SegmentReadState state;
    protected final FieldInfos fieldInfos;
    protected final IntObjectHashMap<E> fields;
    private final GenericFlatVectorReaders genericReaders;
    private final String centroidExtension;
    private final String clusterExtension;
    private final int versionDirectIo;
    private final int versionOnDiskMerge;
    private final float dynamicVisitRatio;
    protected int versionMeta = -1;

    @SuppressWarnings("this-escape")
    protected IVFVectorsReader(
        SegmentReadState state,
        GenericFlatVectorReaders.LoadFlatVectorsReader loadReader,
        String codecName,
        String centroidExtension,
        String clusterExtension,
        String metaExtension,
        int versionStart,
        int versionCurrent,
        int versionDirectIo,
        int versionOnDiskMerge,
        float dynamicVisitRatio
    ) throws IOException {
        this.state = state;
        this.fieldInfos = state.fieldInfos;
        this.fields = new IntObjectHashMap<>();
        this.genericReaders = new GenericFlatVectorReaders();
        this.centroidExtension = centroidExtension;
        this.clusterExtension = clusterExtension;
        this.versionDirectIo = versionDirectIo;
        this.versionOnDiskMerge = versionOnDiskMerge;
        this.dynamicVisitRatio = dynamicVisitRatio;
        String meta = IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, metaExtension);

        int versionMeta = -1;
        try (ChecksumIndexInput ivfMeta = state.directory.openChecksumInput(meta)) {
            Throwable priorE = null;
            try {
                versionMeta = CodecUtil.checkIndexHeader(
                    ivfMeta,
                    codecName,
                    versionStart,
                    versionCurrent,
                    state.segmentInfo.getId(),
                    state.segmentSuffix
                );
                this.versionMeta = versionMeta;
                readFields(ivfMeta, versionMeta, genericReaders, loadReader);
            } catch (Throwable exception) {
                priorE = exception;
            } finally {
                CodecUtil.checkFooter(ivfMeta, priorE);
            }
            ivfCentroids = openDataInput(state, versionMeta, centroidExtension, codecName, versionStart, versionCurrent, state.context);
            ivfClusters = openDataInput(state, versionMeta, clusterExtension, codecName, versionStart, versionCurrent, state.context);
        } catch (Throwable t) {
            IOUtils.closeWhileHandlingException(this);
            throw t;
        }
    }

    /**
     * Copy constructor used to build a merge instance: shares everything with {@code other} but uses
     * the provided flat vector readers.
     */
    protected IVFVectorsReader(IVFVectorsReader<E> other, GenericFlatVectorReaders genericReaders) {
        this.state = other.state;
        this.fieldInfos = other.fieldInfos;
        this.fields = other.fields;
        this.genericReaders = genericReaders;
        this.centroidExtension = other.centroidExtension;
        this.clusterExtension = other.clusterExtension;
        this.versionDirectIo = other.versionDirectIo;
        this.versionOnDiskMerge = other.versionOnDiskMerge;
        this.dynamicVisitRatio = other.dynamicVisitRatio;
        this.versionMeta = other.versionMeta;
        this.ivfCentroids = other.ivfCentroids;
        this.ivfClusters = other.ivfClusters;
    }

    public abstract CentroidIterator getCentroidIterator(
        FieldInfo fieldInfo,
        int numCentroids,
        IndexInput centroids,
        QueryTarget queryTarget,
        AcceptDocs acceptDocs,
        float approximateCost,
        KnnVectorValues values,
        float visitRatio
    ) throws IOException;

    /**
     * Returns the number of vectors in the selected slice, or the segment total if no slice is selected.
     * Readers of sliced segments must advance {@code centroidSlice} past the per-slice vector counts
     * even when {@code esAcceptDocs} is {@code null}.
     */
    protected int getNumberOfVectors(E entry, KnnVectorValues values, IndexInput centroidSlice, ESAcceptDocs esAcceptDocs)
        throws IOException {
        return values.size();
    }

    protected static IndexInput openDataInput(
        SegmentReadState state,
        int versionMeta,
        String fileExtension,
        String codecName,
        int versionStart,
        int versionCurrent,
        IOContext context
    ) throws IOException {
        final String fileName = IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, fileExtension);
        final IndexInput in = state.directory.openInput(fileName, context);
        try {
            final int versionVectorData = CodecUtil.checkIndexHeader(
                in,
                codecName,
                versionStart,
                versionCurrent,
                state.segmentInfo.getId(),
                state.segmentSuffix
            );
            if (versionMeta != versionVectorData) {
                throw new CorruptIndexException(
                    "Format versions mismatch: meta=" + versionMeta + ", " + codecName + "=" + versionVectorData,
                    in
                );
            }
            CodecUtil.retrieveChecksum(in);
            return in;
        } catch (Throwable t) {
            IOUtils.closeWhileHandlingException(in);
            throw t;
        }
    }

    private void readFields(
        ChecksumIndexInput meta,
        int versionMeta,
        GenericFlatVectorReaders genericFields,
        GenericFlatVectorReaders.LoadFlatVectorsReader loadReader
    ) throws IOException {
        for (int fieldNumber = meta.readInt(); fieldNumber != -1; fieldNumber = meta.readInt()) {
            final FieldInfo info = fieldInfos.fieldInfo(fieldNumber);
            if (info == null) {
                throw new CorruptIndexException("Invalid field number: " + fieldNumber, meta);
            }

            final String rawVectorFormat = meta.readString();
            final boolean useDirectIOReads = versionMeta >= versionDirectIo && meta.readByte() == 1;
            final boolean onDiskMerge = versionOnDiskMerge >= 0 && versionMeta >= versionOnDiskMerge && meta.readByte() == 1;
            E fieldEntry = readField(meta, info, rawVectorFormat, useDirectIOReads);
            genericFields.loadField(fieldNumber, fieldEntry, onDiskMerge, loadReader);

            fields.put(info.number, fieldEntry);
        }
    }

    private E readField(IndexInput input, FieldInfo info, String rawVectorFormat, boolean useDirectIOReads) throws IOException {
        final VectorEncoding vectorEncoding = readVectorEncoding(input);
        final VectorSimilarityFunction similarityFunction = readSimilarityFunction(input);
        if (similarityFunction != info.getVectorSimilarityFunction()) {
            throw new IllegalStateException(
                "Inconsistent vector similarity function for field=\""
                    + info.name
                    + "\"; "
                    + similarityFunction
                    + " != "
                    + info.getVectorSimilarityFunction()
            );
        }
        final int numCentroids = input.readInt();
        final long centroidOffset = input.readLong();
        final long centroidLength = input.readLong();
        final float[] globalCentroid = new float[info.getVectorDimension()];
        long postingListOffset = -1;
        long postingListLength = 0;
        float globalCentroidDp = 0;
        if (centroidLength > 0) {
            postingListOffset = input.readLong();
            postingListLength = input.readLong();
            input.readFloats(globalCentroid, 0, globalCentroid.length);
            globalCentroidDp = Float.intBitsToFloat(input.readInt());
        }
        return doReadField(
            input,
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
            globalCentroidDp
        );
    }

    protected abstract E doReadField(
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
    ) throws IOException;

    private static VectorSimilarityFunction readSimilarityFunction(DataInput input) throws IOException {
        final int i = input.readInt();
        if (i < 0 || i >= SIMILARITY_FUNCTIONS.size()) {
            throw new IllegalArgumentException("invalid distance function: " + i);
        }
        return SIMILARITY_FUNCTIONS.get(i);
    }

    private static VectorEncoding readVectorEncoding(DataInput input) throws IOException {
        final int encodingId = input.readInt();
        if (encodingId < 0 || encodingId >= VectorEncoding.values().length) {
            throw new CorruptIndexException("Invalid vector encoding id: " + encodingId, input);
        }
        return VectorEncoding.values()[encodingId];
    }

    @Override
    public final void checkIntegrity() throws IOException {
        for (var reader : genericReaders.allReaders()) {
            reader.checkIntegrity();
        }
        CodecUtil.checksumEntireFile(ivfCentroids);
        CodecUtil.checksumEntireFile(ivfClusters);
    }

    @Override
    public final KnnVectorsReader getMergeInstance() throws IOException {
        return mergeInstance(genericReaders.getMergeInstance());
    }

    /** Builds a merge instance of this reader backed by the given flat vector merge readers. */
    protected abstract IVFVectorsReader<E> mergeInstance(GenericFlatVectorReaders genericReaders);

    @Override
    public final void finishMerge() throws IOException {
        for (var reader : genericReaders.allReaders()) {
            reader.finishMerge();
        }
    }

    protected FlatVectorsReader getReaderForField(String field) {
        FieldInfo info = fieldInfos.fieldInfo(field);
        if (info == null) throw new IllegalArgumentException("Could not find field [" + field + "]");
        return genericReaders.getReaderForField(info.number);
    }

    @Override
    public final FloatVectorValues getFloatVectorValues(String field) throws IOException {
        return getReaderForField(field).getFloatVectorValues(field);
    }

    @Override
    public final ByteVectorValues getByteVectorValues(String field) throws IOException {
        return getReaderForField(field).getByteVectorValues(field);
    }

    /**
     * Returns true if this field has an IVF structure (centroids), false if it should fall back to the raw delegate.
     */
    private boolean hasIvfStructure(String field) {
        return numPostingLists(field) > 0;
    }

    /** How many posting lists the field holds in this segment, or 0 if it has no IVF structure. */
    public int numPostingLists(String field) {
        final FieldInfo fieldInfo = state.fieldInfos.fieldInfo(field);
        if (fieldInfo == null || fieldInfo.getVectorDimension() == 0) {
            return 0;
        }
        FieldEntry entry = fields.get(fieldInfo.number);
        return entry == null ? 0 : entry.numCentroids;
    }

    @Override
    public final void search(String field, float[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        if (hasIvfStructure(field)) {
            doSearch(field, new QueryTarget.FloatQuery(target, QueryTransformCache.NONE), knnCollector, acceptDocs);
        } else {
            assert segmentScan(knnCollector) == null : "only a search of posting lists can be split into parts";
            getReaderForField(field).search(field, target, knnCollector, acceptDocs);
        }
    }

    @Override
    public final void search(String field, byte[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        if (hasIvfStructure(field)) {
            doSearch(field, new QueryTarget.ByteQuery(target, QueryTransformCache.NONE), knnCollector, acceptDocs);
        } else {
            assert segmentScan(knnCollector) == null : "only a search of posting lists can be split into parts";
            // No IVF structure — byte fields on legacy codecs (which skip byte IVF indexing) fall
            // through here. Inline brute-force matches main's behavior and is required for CheckIndex
            // compatibility (delegating to getReaderForField().search() fails CheckIndex validation).
            final FieldInfo fieldInfo = state.fieldInfos.fieldInfo(field);
            final ByteVectorValues values = getReaderForField(field).getByteVectorValues(field);
            for (int i = 0; i < values.size(); i++) {
                final float score = fieldInfo.getVectorSimilarityFunction().compare(target, values.vectorValue(i));
                knnCollector.collect(values.ordToDoc(i), score);
                if (knnCollector.earlyTerminated()) {
                    return;
                }
            }
        }
    }

    /**
     * Plans the scan that the collector's search strategy shares between the parts of a search of this segment, and visits no
     * posting list: called once, before the parts start, so that they find the posting lists they take listed. Only for a
     * field with posting lists ({@link #hasIvfStructure}).
     */
    public final void planSegmentScan(String field, float[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        planSegmentScan(field, new QueryTarget.FloatQuery(target, QueryTransformCache.NONE), knnCollector, acceptDocs);
    }

    /** As {@link #planSegmentScan(String, float[], KnnCollector, AcceptDocs)}, for a byte query. */
    public final void planSegmentScan(String field, byte[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        planSegmentScan(field, new QueryTarget.ByteQuery(target, QueryTransformCache.NONE), knnCollector, acceptDocs);
    }

    private void planSegmentScan(String field, QueryTarget target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        final IVFSegmentScan segmentScan = segmentScan(knnCollector);
        assert segmentScan != null && hasIvfStructure(field) : "only a search of posting lists split into parts is planned ahead";
        final FieldQuery<E> query = fieldQuery(field, target, knnCollector, acceptDocs);
        assert query != null : "a field with posting lists has vectors";
        final SegmentSearchPlan plan = planSearch(query, knnCollector, acceptDocs);
        if (plan == null) {
            segmentScan.nothingToSearch();
            return;
        }
        // Only one thread can advance the centroid order. So that no part waits for another, the lists they take are listed here.
        // A filtered search goes on past its budget, and its parts with it: the lists it may go on to are listed too.
        final long budget = plan.budget();
        final long listed = plan.acceptBits() == null
            ? budget
            : filteredContinuationBudget(budget, plan.percentFiltered(), knnCollector.k());
        final PostingListBounds bounds = postingListBounds(query.fieldInfo(), query.entry());
        segmentScan.setPlan(
            plan,
            postingOrder(plan.centroidOrder(), listed, bounds),
            sharedQuantizedQueryBytes(query.fieldInfo(), query.entry()),
            query.entry().postingListSlice(ivfClusters)
        );
    }

    /** A query of the segment's field: what planning a search and visiting posting lists both need. */
    private record FieldQuery<F extends FieldEntry>(
        FieldInfo fieldInfo,
        F entry,
        QueryTarget target,
        ESAcceptDocs esAcceptDocs,
        KnnVectorValues values
    ) {}

    /** The query of the field, or null if the segment has no vectors for it. */
    private FieldQuery<E> fieldQuery(String field, QueryTarget target, KnnCollector knnCollector, AcceptDocs acceptDocs)
        throws IOException {
        final FieldInfo fieldInfo = state.fieldInfos.fieldInfo(field);
        final E entry = fields.get(fieldInfo.number);
        if (hasNoVectors(fieldInfo, entry)) {
            return null;
        }
        final int queryDimension = target.dimension();
        if (fieldInfo.getVectorDimension() != queryDimension) {
            throw new IllegalArgumentException(
                "vector query dimension: " + queryDimension + " differs from field dimension: " + fieldInfo.getVectorDimension()
            );
        }

        final ESAcceptDocs esAcceptDocs;
        if (acceptDocs instanceof ESAcceptDocs) {
            esAcceptDocs = (ESAcceptDocs) acceptDocs;
        } else {
            esAcceptDocs = null;
        }

        final KnnVectorValues values = vectorValues(fieldInfo);
        if (values == null) {
            return null;
        }
        // the query target, with the transformations of its vector shared across the leaves of the query, if any
        final QueryTransformCache transformCache = knnCollector.getSearchStrategy() instanceof IVFKnnSearchStrategy ivfSearchStrategy
            ? ivfSearchStrategy.getQueryTransformCache()
            : QueryTransformCache.NONE;
        final QueryTarget queryTarget = switch (target) {
            case QueryTarget.FloatQuery fq -> new QueryTarget.FloatQuery(fq.vector(), transformCache);
            case QueryTarget.ByteQuery bq -> new QueryTarget.ByteQuery(bq.vector(), transformCache);
        };
        return new FieldQuery<>(fieldInfo, entry, queryTarget, esAcceptDocs, values);
    }

    /**
     * Shared IVF search implementation. Uses the sealed {@link QueryTarget} to dispatch between
     * native byte[] quantization and float[] quantization paths.
     */
    private void doSearch(String field, QueryTarget target, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        final FieldQuery<E> query = fieldQuery(field, target, knnCollector, acceptDocs);
        if (query == null) {
            return;
        }
        final IVFSegmentScan scan = segmentScan(knnCollector);
        if (scan == null) {
            searchAlone(query, knnCollector, acceptDocs);
        } else {
            searchPart(query, scan, knnCollector, acceptDocs);
        }
    }

    /** A search on its own: it walks the centroid order as it visits, one posting list prefetched ahead of the one it scores. */
    private void searchAlone(FieldQuery<E> query, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        final SegmentSearchPlan plan = planSearch(query, knnCollector, acceptDocs);
        if (plan == null) {
            return; // no vectors in this segment / slice
        }
        // TODO we may want to prefetch more, with a limit so we don't prefetch many lists we won't end up scoring
        CentroidIterator postings = new PrefetchingCentroidIterator(plan.centroidOrder(), query.entry().postingListSlice(ivfClusters));
        PostingVisitor visitor = postingVisitor(query, plan.acceptBits());
        IVFSegmentScan.visitPostingLists(postings, plan, visitor, knnCollector, 0, 0);
    }

    /** One part of a search split into parts: it takes posting lists from the order planned before they started. */
    private void searchPart(FieldQuery<E> query, IVFSegmentScan scan, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        final SegmentSearchPlan plan = scan.plan();
        if (plan == null) {
            return; // no vectors in this segment / slice
        }
        // own live docs per part (Lucene's test readers check that the acquiring thread reads them); a filter's are shared
        Bits visitorBits = acceptDocs instanceof ESAcceptDocs.BitsAcceptDocs ? acceptDocs.bits() : plan.acceptBits();
        PostingVisitor visitor = postingVisitor(query, visitorBits);
        Map<Integer, QueryQuantizerResult> sharedQuantizedQueries = scan.sharedQuantizedQueries();
        if (sharedQuantizedQueries != null) {
            visitor.setQuantizedQueryCache(sharedQuantizedQueries);
        }
        scan.search(visitor, query.entry().postingListSlice(ivfClusters), knnCollector);
    }

    private PostingVisitor postingVisitor(FieldQuery<E> query, Bits acceptBits) throws IOException {
        return getPostingVisitor(
            query.fieldInfo(),
            query.values(),
            query.entry().postingListSlice(ivfClusters),
            query.target(),
            acceptBits,
            query.entry().centroidSlice(ivfCentroids),
            query.esAcceptDocs()
        );
    }

    private KnnVectorValues vectorValues(FieldInfo fieldInfo) throws IOException {
        return fieldInfo.getVectorEncoding().equals(VectorEncoding.BYTE)
            ? getByteVectorValues(fieldInfo.name)
            : getFloatVectorValues(fieldInfo.name);
    }

    /** The scan this search shares with other parts of the same segment's search, or null if it searches alone. */
    private static IVFSegmentScan segmentScan(KnnCollector knnCollector) {
        return knnCollector.getSearchStrategy() instanceof IVFKnnSearchStrategy ivfStrategy ? ivfStrategy.getSegmentScan() : null;
    }

    /** What any search of the segment needs before it visits a posting list. Null if the segment (or slice) has no vectors. */
    private SegmentSearchPlan planSearch(FieldQuery<E> query, KnnCollector knnCollector, AcceptDocs acceptDocs) throws IOException {
        final E entry = query.entry();
        final KnnVectorValues values = query.values();
        final ESAcceptDocs esAcceptDocs = query.esAcceptDocs();
        final IndexInput centroids = entry.centroidSlice(ivfCentroids);
        final int numVectors = getNumberOfVectors(entry, values, centroids, esAcceptDocs);
        if (numVectors == 0) {
            return null;
        }
        final float approximateCost;
        if (esAcceptDocs instanceof ESAcceptDocs.ESAcceptDocsAll) {
            approximateCost = numVectors;
        } else {
            approximateCost = esAcceptDocs == null ? acceptDocs.cost() : esAcceptDocs.approximateCost();
        }
        float percentFiltered = Math.clamp(approximateCost / numVectors, 0f, 1f);
        int k = knnCollector.k();
        int numCands = k;
        float visitRatio = dynamicVisitRatio;
        // Search strategy may be null if this is being called from checkIndex (e.g. from a test)
        if (knnCollector.getSearchStrategy() instanceof IVFKnnSearchStrategy ivfSearchStrategy) {
            visitRatio = ivfSearchStrategy.getVisitRatio();
            numCands = ivfSearchStrategy.getNumCands();
            k = ivfSearchStrategy.getK();
        }
        if (visitRatio == dynamicVisitRatio) {
            visitRatio = segmentVisitRatio(numCands, k, numVectors);
        }
        CentroidIterator centroidOrder = getCentroidIterator(
            query.fieldInfo(),
            entry.numCentroids,
            centroids,
            query.target(),
            acceptDocs,
            approximateCost,
            values,
            visitRatio
        );
        long budget = maxVectorsToVisit(entry, visitRatio, numVectors);
        return new SegmentSearchPlan(centroidOrder, budget, numVectors, percentFiltered, acceptDocs.bits());
    }

    /**
     * How many entries a filtered search is expected to visit, if the filter's matches are spread evenly over the posting lists.
     * Past its budget it goes on until it scored twice the filter's share of the budget, at most half of it and at least k docs;
     * an entry it visits scores {@code percentFiltered} of a doc. Its parts take lists up to these entries.
     */
    static long filteredContinuationBudget(long budget, float percentFiltered, int k) {
        if (percentFiltered <= 0f) {
            return budget;
        }
        // the docs it scores over the docs an entry scores: min(2 budget pf, budget / 2) / pf, and at least k / pf
        double entries = Math.max(Math.min(2.0 * budget, budget / (2.0 * percentFiltered)), k / (double) percentFiltered);
        return Math.max(budget, (long) Math.ceil(entries));
    }

    /**
     * The posting lists a budget of entries can reach, best first: listed until the fewest entries they hold, by their lengths,
     * reach the budget. So a search on its own visits none past them within the budget.
     */
    static PostingMetadata[] postingOrder(CentroidIterator centroidOrder, long budget, PostingListBounds bounds) throws IOException {
        List<PostingMetadata> order = new ArrayList<>();
        for (long fewestEntries = 0; fewestEntries < budget && centroidOrder.hasNext();) {
            PostingMetadata posting = centroidOrder.nextPosting();
            order.add(posting);
            fewestEntries += bounds.fewestEntries(posting.length());
        }
        return order.toArray(PostingMetadata[]::new);
    }

    /**
     * The fewest entries the field's posting lists hold, by their lengths, as the format lays them out: what a scan's plan lists
     * them by, a list's entry count being only in its header.
     */
    protected abstract PostingListBounds postingListBounds(FieldInfo fieldInfo, E entry) throws IOException;

    /**
     * Returns the size of the query quantized against one centroid if the parts of a split search share quantized queries
     * ({@link PostingVisitor#setQuantizedQueryCache}), or 0 if they don't.
     */
    protected int sharedQuantizedQueryBytes(FieldInfo fieldInfo, E entry) {
        return 0;
    }

    /**
     * The fewest entries a posting list holds, by its length in bytes.
     * @param maxEntryBytes the most bytes an entry takes, its doc id included
     * @param maxOverheadBytes the most bytes a list takes on top of {@code maxEntryBytes} an entry: its header, for one
     */
    protected record PostingListBounds(long maxEntryBytes, long maxOverheadBytes) {

        /** The most bytes a vint takes. */
        public static final int MAX_VINT_BYTES = 5;

        public PostingListBounds {
            assert 0 < maxEntryBytes && 0 <= maxOverheadBytes : "bounds [" + maxEntryBytes + ", " + maxOverheadBytes + "]";
        }

        /**
         * For lists of a header, then blocks of entries, each led by its doc ids as {@link DocIdsWriter} writes them: any block
         * of at least 3 entries takes at most 4 bytes a doc ({@code BPV_32} writes no vint and {@code DELTA_BPV_16} takes at most
         * {@code 5 + 2 * count <= 4 * count}), and a shorter tail block exceeds 4 bytes a doc by at most {@link #MAX_VINT_BYTES},
         * counted with the header.
         * @param entryBytes the bytes an entry takes besides its doc id
         * @param maxHeaderBytes the most bytes a list's header takes
         */
        public static PostingListBounds withDocIdBlocks(long entryBytes, long maxHeaderBytes, int blockSize) {
            assert blockSize >= 3 : "DocIdsWriter bounds assume blockSize >= 3, got [" + blockSize + "]";
            return new PostingListBounds(entryBytes + Integer.BYTES, maxHeaderBytes + MAX_VINT_BYTES);
        }

        /** The fewest entries a list of this length holds. */
        long fewestEntries(long length) {
            return Math.max(0, length - maxOverheadBytes) / maxEntryBytes;
        }
    }

    /**
     * The cap on the number of (posting-member) vectors the search loop may visit. The default accounts for
     * SOAR overspill, which can place a vector in up to two postings, by allowing 2x the visit-ratio budget.
     * Subclasses may override to use a different budgeting model (e.g. an experiment-only posting/head-count
     * budget where the centroid iterator's own bound governs how many postings are drained).
     */
    protected long maxVectorsToVisit(E entry, float visitRatio, int numVectors) {
        return visitBudget(visitRatio, numVectors);
    }

    /** The dynamic visit ratio of a segment. Public so that query-side work estimates agree with the search loop. */
    public static float segmentVisitRatio(int numCands, int k, int numVectors) {
        return Math.min(computeDynamicVisitRatio(numCands, k) * computeSmallSegmentBoost(k, numVectors), computeSegmentSizeCap(numVectors));
    }

    /** The posting list entries a search visits: twice the visit ratio, as SOAR puts a vector in up to two posting lists. */
    public static long visitBudget(float visitRatio, int numVectors) {
        return (long) (2.0 * visitRatio * numVectors);
    }

    private static boolean hasNoVectors(FieldInfo fieldInfo, FieldEntry fieldEntry) {
        return fieldInfo.getVectorDimension() == 0
            || fieldEntry == null
            || (fieldEntry.numCentroids() == 0 && fieldEntry.postingListLength == 0L && fieldEntry.centroidLength == 0L);
    }

    /**
     * Computes the dynamic visit ratio using the Two-Signal model.
     * The formula blends the num_candidates/k ratio signal with the k magnitude signal.
     */
    static float computeDynamicVisitRatio(int numCands, int k) {
        double r = (double) numCands / Math.max(k, 1);
        double z = RATIO_WEIGHT * logScale(r - 1.0, LOG1P_R_MAX) + K_WEIGHT * logScale(k, LOG1P_K_MAX);
        return (float) (V_MIN + (V_MAX - V_MIN) * z);
    }

    private static double logScale(double value, double log1pMax) {
        return Math.clamp(Math.log1p(value) / log1pMax, 0.0, 1.0);
    }

    /**
     * Computes a small-segment boost multiplier for the dynamic visit ratio.
     * Segments below {@link #BOOST_REF_SIZE} vectors have less well-formed IVF clusters, so the base
     * dynamic formula under-provisions. This multiplier compensates with a power-law that decays to 1.0
     * at the reference size. A mild k-scaling factor accounts for higher k needing slightly more budget.
     * <p>
     * Formula: boost = max(1.0, (BOOST_REF_SIZE / N)^0.3 * (k / 10)^0.1 * recallFactor)
     *
     * @param k the number of nearest neighbors requested
     * @param numVectors number of vectors in the segment
     * @return the boost multiplier (>= 1.0)
     */
    static float computeSmallSegmentBoost(int k, int numVectors) {
        // numVectors <= 0 is already guarded at the call site (search returns early on an empty
        // segment); handle it defensively here too, mirroring computeSegmentSizeCap, so the
        // division below can never see a zero divisor. Returning 1.0f means "no boost".
        if (numVectors <= 0 || numVectors >= BOOST_REF_SIZE) {
            return 1.0f;
        }
        double sizeScale = Math.pow((double) BOOST_REF_SIZE / numVectors, BOOST_EXPONENT);
        double kScale = Math.pow((double) Math.max(k, 1) / BOOST_K_REF, BOOST_K_EXPONENT);
        double recallScale = 0.1 / (1.0 - DEFAULT_TARGET_RECALL);
        return (float) Math.max(1.0, sizeScale * kScale * recallScale);
    }

    /**
     * Computes a segment-size-aware cap on the visit ratio.
     * Larger segments have better-formed IVF clusters and need a lower visit ratio to achieve the target recall.
     * The power-law curve is calibrated on multi-dataset experiments (GIST-1M, Wiki-Cohere, MSMarco-130M).
     * <p>
     * Formula: cap = {@link #CAP_COEFFICIENT} * ({@link #CAP_REF_SIZE} / numVectors)^{@link #CAP_EXPONENT}
     *              * (0.1 / (1 - targetRecall))
     *
     * @param numVectors number of vectors in the segment
     * @return the upper-bound visit ratio for this segment size
     */
    static float computeSegmentSizeCap(int numVectors) {
        if (numVectors <= 0) {
            return (float) V_MAX;
        }
        double sizeScale = Math.pow((double) CAP_REF_SIZE / numVectors, CAP_EXPONENT);
        double recallScale = 0.1 / (1.0 - DEFAULT_TARGET_RECALL);
        return (float) Math.min(1.0, CAP_COEFFICIENT * sizeScale * recallScale);
    }

    @Override
    public Map<String, Long> getOffHeapByteSize(FieldInfo fieldInfo) {
        var raw = getReaderForField(fieldInfo.name).getOffHeapByteSize(fieldInfo);
        FieldEntry fe = fields.get(fieldInfo.number);
        if (fe == null) {
            return raw;
        }

        var centroidsClusters = Map.of(centroidExtension, fe.centroidLength, clusterExtension, fe.postingListLength);
        return KnnVectorsReader.mergeOffHeapByteSizeMaps(raw, centroidsClusters);
    }

    @Override
    public void close() throws IOException {
        List<Closeable> closeables = new ArrayList<>(genericReaders.allReaders());
        Collections.addAll(closeables, ivfCentroids, ivfClusters);
        IOUtils.close(closeables);
    }

    protected static class FieldEntry implements GenericFlatVectorReaders.Field {
        protected final String rawVectorFormatName;
        protected final boolean useDirectIOReads;
        protected final VectorSimilarityFunction similarityFunction;
        protected final VectorEncoding vectorEncoding;
        protected final int numCentroids;
        protected final long centroidOffset;
        protected final long centroidLength;
        protected final long postingListOffset;
        protected final long postingListLength;
        protected final float[] globalCentroid;
        protected final float globalCentroidDp;
        protected final int bulkSize;

        public FieldEntry(
            String rawVectorFormatName,
            boolean useDirectIOReads,
            VectorSimilarityFunction similarityFunction,
            VectorEncoding vectorEncoding,
            int numCentroids,
            long centroidOffset,
            long centroidLength,
            long postingListOffset,
            long postingListLength,
            float[] globalCentroid,
            float globalCentroidDp,
            int bulkSize
        ) {
            this.rawVectorFormatName = rawVectorFormatName;
            this.useDirectIOReads = useDirectIOReads;
            this.similarityFunction = similarityFunction;
            this.vectorEncoding = vectorEncoding;
            this.numCentroids = numCentroids;
            this.centroidOffset = centroidOffset;
            this.centroidLength = centroidLength;
            this.postingListOffset = postingListOffset;
            this.postingListLength = postingListLength;
            this.globalCentroid = globalCentroid;
            this.globalCentroidDp = globalCentroidDp;
            this.bulkSize = bulkSize;
        }

        @Override
        public String rawVectorFormatName() {
            return rawVectorFormatName;
        }

        @Override
        public boolean useDirectIOReads() {
            return useDirectIOReads;
        }

        public int numCentroids() {
            return numCentroids;
        }

        public float[] globalCentroid() {
            return globalCentroid;
        }

        public float globalCentroidDp() {
            return globalCentroidDp;
        }

        public VectorSimilarityFunction similarityFunction() {
            return similarityFunction;
        }

        public IndexInput centroidSlice(IndexInput centroidFile) throws IOException {
            return centroidFile.slice("centroids", centroidOffset, centroidLength);
        }

        public IndexInput postingListSlice(IndexInput postingListFile) throws IOException {
            return postingListFile.slice("postingLists", postingListOffset, postingListLength);
        }

        public int getBulkSize() {
            return bulkSize;
        }

        public int numSlices() {
            return -1;
        }
    }

    /**
     * Read the raw centroids and cluster sizes for the given field from this segment.
     * Used by the adaptive merge strategy to bootstrap K-means with prior segment centroids.
     * Implementations may return {@code null} if the format does not support reading centroid data
     * (e.g. because the layout differs from the writer that consumes this data).
     *
     * @param fieldName the vector field to read centroids for
     * @return centroid data, or {@code null} if unavailable
     */
    public abstract CentroidData<?> readCentroidData(String fieldName) throws IOException;

    /**
     * Reads the posting offsets written by {@link FlatCentroidIndexWriter}. The table immediately precedes
     * the raw centroids and includes a parent ordinal per entry only when the index has parent centroids.
     */
    protected final long[] readPostingListOffsets(E entry, KnnVectorValues values, IndexInput centroidSlice, long rawCentroidsSize)
        throws IOException {
        // Skip the per-slice counts and the vector-to-centroid lookup to reach the parent count.
        int numVectors = values == null ? 0 : getNumberOfVectors(entry, values, centroidSlice, null);
        int numCentroids = entry.numCentroids();
        centroidSlice.skipBytes(DirectWriter.bytesRequired(numVectors, DirectWriter.bitsRequired(numCentroids)));
        boolean hasParents = centroidSlice.readVInt() > 0;
        long offsetTableEntrySize = 2L * Long.BYTES + (hasParents ? Integer.BYTES : 0);
        centroidSlice.seek(centroidSlice.length() - rawCentroidsSize - offsetTableEntrySize * numCentroids);

        long[] offsets = new long[numCentroids];
        for (int i = 0; i < numCentroids; i++) {
            offsets[i] = centroidSlice.readLong();
            centroidSlice.readLong(); // length
            if (hasParents) {
                centroidSlice.readInt(); // parent ordinal
            }
        }
        return offsets;
    }

    /**
     * Container for centroid data read from an existing segment. The centroid vectors are
     * exposed as a streaming {@link ClusteringFloatVectorValues}
     * so the merge path can iterate them without materializing the full {@code float[N][dim]}
     * on the heap. The optional {@code backing} {@link IndexInput} owns any sliced resources
     * required by the streaming view; {@link #close()} releases it.
     */
    public static final class CentroidData<V> implements Closeable {
        private final int numCentroids;
        private final ClusteringVectorValues<V> centroids;
        private final int[] clusterSizes;
        private final float[] globalCentroid;
        private final IndexInput backing;

        // Note: ESNextDiskBBQVectorsReader.readCentroidData() handles type dispatch (float vs byte) correctly.
        // Other reader implementations (ES940, ES920) should follow the same pattern if they add byte support.
        public CentroidData(ClusteringVectorValues<V> centroids, int[] clusterSizes, float[] globalCentroid, IndexInput backing) {
            assert centroids.size() == clusterSizes.length;
            this.numCentroids = centroids.size();
            this.centroids = centroids;
            this.clusterSizes = clusterSizes;
            this.globalCentroid = globalCentroid;
            this.backing = backing;
        }

        public int numCentroids() {
            return numCentroids;
        }

        public ClusteringVectorValues<V> centroids() {
            return centroids;
        }

        public int[] clusterSizes() {
            return clusterSizes;
        }

        public float[] globalCentroid() {
            return globalCentroid;
        }

        @Override
        public void close() throws IOException {
            if (backing != null) {
                backing.close();
            }
        }
    }

    public abstract PostingVisitor getPostingVisitor(
        FieldInfo fieldInfo,
        KnnVectorValues values,
        IndexInput postingsLists,
        QueryTarget queryTarget,
        Bits needsScoring,
        IndexInput centroidSlice,
        ESAcceptDocs acceptDocs
    ) throws IOException;

    /** The query quantized against one centroid. Computed once per centroid, and shared by the parts of a segment's search. */
    public record QueryQuantizerResult(OptimizedScalarQuantizer.QuantizationResult queryCorrections, ScoringQuery quantizedTarget) {}

    public interface PostingVisitor {
        /** returns the number of documents in the posting list */
        int resetPostingsScorer(PostingMetadata metadata) throws IOException;

        /**
         * Sets the cache of quantized queries shared by the parts of a split search, so that the query is quantized once per
         * centroid; {@code null} goes back to the visitor's own cache. Only formats that report
         * {@link IVFVectorsReader#sharedQuantizedQueryBytes} use it.
         */
        default void setQuantizedQueryCache(@Nullable Map<Integer, QueryQuantizerResult> cache) {}

        /** returns the number of scored documents */
        int visit(KnnCollector collector) throws IOException;

        /**
         * Whether docs with this best score should be offered to the collector. Ties with its worst hit are offered too: the
         * collector breaks them by doc id, so the hits don't depend on visiting order or on how a search was split.
         */
        static boolean isCompetitive(KnnCollector collector, float bestScore) {
            return collector.minCompetitiveSimilarity() <= bestScore;
        }
    }

}
