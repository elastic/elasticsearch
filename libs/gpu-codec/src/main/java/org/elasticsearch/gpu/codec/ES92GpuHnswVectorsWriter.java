/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gpu.codec;

import com.nvidia.cuvs.CagraIndex;
import com.nvidia.cuvs.CagraIndexParams;
import com.nvidia.cuvs.CuVSMatrix;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.KnnFieldVectorsWriter;
import org.apache.lucene.codecs.KnnVectorsWriter;
import org.apache.lucene.codecs.hnsw.FlatFieldVectorsWriter;
import org.apache.lucene.codecs.hnsw.FlatVectorsFormat;
import org.apache.lucene.codecs.hnsw.FlatVectorsWriter;
import org.apache.lucene.codecs.lucene95.HasIndexSlice;
import org.apache.lucene.codecs.lucene99.Lucene99FlatVectorsWriter;
import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.MergeState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.Sorter;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MemorySegmentAccessInput;
import org.apache.lucene.util.IORunnable;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.hnsw.HnswGraph;
import org.apache.lucene.util.hnsw.HnswGraph.NodesIterator;
import org.apache.lucene.util.hnsw.HnswGraphBuilder;
import org.apache.lucene.util.hnsw.HnswGraphSearcher;
import org.apache.lucene.util.hnsw.NeighborArray;
import org.apache.lucene.util.hnsw.OnHeapHnswGraph;
import org.apache.lucene.util.hnsw.RandomVectorScorerSupplier;
import org.apache.lucene.util.packed.DirectMonotonicWriter;
import org.apache.lucene.util.quantization.BaseQuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedVectorsReader;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Strings;
import org.elasticsearch.gpu.GPUSupport;
import org.elasticsearch.index.codec.vectors.ES814ScalarQuantizedVectorsFormat;
import org.elasticsearch.index.codec.vectors.IndexingKnnVectorsWriter;
import org.elasticsearch.index.codec.vectors.es93.ES93BinaryQuantizedVectorsFormat;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsReader.SIMILARITY_FUNCTIONS;
import static org.apache.lucene.search.DocIdSetIterator.NO_MORE_DOCS;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.LUCENE99_HNSW_META_CODEC_NAME;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.LUCENE99_HNSW_META_EXTENSION;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.LUCENE99_HNSW_VECTOR_INDEX_CODEC_NAME;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.LUCENE99_HNSW_VECTOR_INDEX_EXTENSION;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.LUCENE99_VERSION_CURRENT;
import static org.elasticsearch.gpu.codec.MemorySegmentUtils.getContiguousMemorySegment;
import static org.elasticsearch.gpu.codec.MemorySegmentUtils.getContiguousPackedMemorySegment;

/**
 * Writer that builds an Nvidia Carga Graph on GPU and then writes it into the Lucene99 HNSW format,
 * so that it can be searched on CPU with Lucene99HNSWVectorReader.
 */
final class ES92GpuHnswVectorsWriter extends IndexingKnnVectorsWriter {
    private static final Logger logger = LogManager.getLogger(ES92GpuHnswVectorsWriter.class);
    private static final long SHALLOW_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ES92GpuHnswVectorsWriter.class);
    private static final int LUCENE99_HNSW_DIRECT_MONOTONIC_BLOCK_SHIFT = 16;
    private static final long DIRECT_COPY_THRESHOLD_IN_BYTES = 128 * 1024 * 1024; // 128MB

    /**
     * CAGRA can't build a graph from fewer than 2 vectors. A graph threshold of 1 skips the graph for segments of up to
     * 2 vectors, so it is the lowest threshold the writer uses, even for formats that otherwise always build a graph.
     */
    private static final int MIN_TINY_SEGMENTS_THRESHOLD = 1;

    private final CuVSResourceManager cuVSResourceManager;
    private final long totalDeviceMemory;
    private final IndexOutput meta, vectorIndex;
    // HNSW parameters of the field: CAGRA's parameters are derived from them, and they're used as is when building on CPU
    private final int M;
    private final int beamWidth;
    private final int tinySegmentsThreshold;

    private final List<FieldWriter> fields = new ArrayList<>();
    private final CuVSMatrix.DataType dataType;

    ES92GpuHnswVectorsWriter(
        CuVSResourceManager cuVSResourceManager,
        long totalDeviceMemory,
        SegmentWriteState state,
        int M,
        int beamWidth,
        FlatVectorsFormat flatVectorsFormat,
        FlatVectorsWriter flatVectorWriter
    ) throws IOException {
        // TODO: pass the CPU graph threshold for GPU hnsw and int8_hnsw (ES93HnswVectorsFormat#HNSW_GRAPH_THRESHOLD, or the
        // field's flat_index_threshold) instead of only skipping the graph for the segments CAGRA can't build one for
        this(cuVSResourceManager, totalDeviceMemory, state, M, beamWidth, flatVectorsFormat, flatVectorWriter, 0);
    }

    /**
     * @param tinySegmentsThreshold the expected search cost below which a segment gets no graph and is searched exhaustively,
     *                              as in {@link org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsWriter}; raised to at least
     *                              1, see {@link #MIN_TINY_SEGMENTS_THRESHOLD}
     */
    ES92GpuHnswVectorsWriter(
        CuVSResourceManager cuVSResourceManager,
        long totalDeviceMemory,
        SegmentWriteState state,
        int M,
        int beamWidth,
        FlatVectorsFormat flatVectorsFormat,
        FlatVectorsWriter flatVectorWriter,
        int tinySegmentsThreshold
    ) throws IOException {
        super(state, flatVectorsFormat, flatVectorWriter);
        this.totalDeviceMemory = totalDeviceMemory;
        assert cuVSResourceManager != null : "CuVSResources must not be null";
        this.cuVSResourceManager = cuVSResourceManager;
        this.M = M;
        this.beamWidth = beamWidth;
        this.tinySegmentsThreshold = Math.max(tinySegmentsThreshold, MIN_TINY_SEGMENTS_THRESHOLD);
        if (flatVectorWriter instanceof ES814ScalarQuantizedVectorsFormat.ES814ScalarQuantizedVectorsWriter) {
            dataType = CuVSMatrix.DataType.BYTE;
        } else {
            // for float32 (hnsw) and bbq (bbq_hnsw) types, we send raw float vectors to GPU
            assert flatVectorWriter instanceof Lucene99FlatVectorsWriter || flatVectorsFormat instanceof ES93BinaryQuantizedVectorsFormat;
            dataType = CuVSMatrix.DataType.FLOAT;
        }
        String metaFileName = IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, LUCENE99_HNSW_META_EXTENSION);
        String indexDataFileName = IndexFileNames.segmentFileName(
            state.segmentInfo.name,
            state.segmentSuffix,
            LUCENE99_HNSW_VECTOR_INDEX_EXTENSION
        );
        boolean success = false;
        try {
            meta = state.directory.createOutput(metaFileName, state.context);
            vectorIndex = state.directory.createOutput(indexDataFileName, state.context);
            CodecUtil.writeIndexHeader(
                meta,
                LUCENE99_HNSW_META_CODEC_NAME,
                LUCENE99_VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix
            );
            CodecUtil.writeIndexHeader(
                vectorIndex,
                LUCENE99_HNSW_VECTOR_INDEX_CODEC_NAME,
                LUCENE99_VERSION_CURRENT,
                state.segmentInfo.getId(),
                state.segmentSuffix
            );
            success = true;
        } finally {
            if (success == false) {
                org.elasticsearch.core.IOUtils.closeWhileHandlingException(this);
            }
        }
    }

    @Override
    public KnnFieldVectorsWriter<?> addField(FieldInfo fieldInfo) throws IOException {
        if (fieldInfo.getVectorEncoding().equals(VectorEncoding.FLOAT32) == false) {
            throw new IllegalArgumentException(
                "Field [" + fieldInfo.name + "] must have FLOAT32 encoding, got: " + fieldInfo.getVectorEncoding()
            );
        }
        @SuppressWarnings("unchecked")
        FlatFieldVectorsWriter<float[]> flatFieldWriter = (FlatFieldVectorsWriter<float[]>) flatVectorWriter.addField(fieldInfo);
        FieldWriter newField = new FieldWriter(flatFieldWriter, fieldInfo);
        fields.add(newField);
        return newField;
    }

    /**
     * Flushes vector data and associated data to disk.
     * <p>
     * This method and the private helpers it calls only need to support FLOAT32.
     * For FlatFieldVectorWriter we only need to support float[] during flush: during indexing users provide floats[], and pass floats to
     * FlatFieldVectorWriter, even when we have a BYTE dataType (i.e. an "int8_hnsw" type).
     * During merging, we use quantized data, so we need to support byte[] too (see {@link ES92GpuHnswVectorsWriter#mergeOneField}),
     * but not here.
     * That's how our other current formats work: use floats during indexing, and quantized data to build graph during merging.
     * </p>
     */
    @Override
    public void flush(int maxDoc, Sorter.DocMap sortMap) throws IOException {
        var started = System.nanoTime();
        flatVectorWriter.flush(maxDoc, sortMap);
        try {
            flushFieldsWithoutMemoryMappedFile(sortMap);
        } catch (Throwable t) {
            throw new IOException("Failed to flush GPU index: ", t);
        }
        var elapsed = System.nanoTime() - started;
        logger.debug("Flush total time [{}ms]", elapsed / 1_000_000.0);
    }

    private void flushFieldsWithoutMemoryMappedFile(Sorter.DocMap sortMap) throws IOException {
        // No tmp file written, or the file cannot be mmapped
        for (FieldWriter field : fields) {
            var started = System.nanoTime();
            var fieldInfo = field.fieldInfo;
            int dims = fieldInfo.getVectorDimension();

            var originalVectors = field.flatFieldVectorsWriter.getVectors();
            final List<float[]> vectorsInSortedOrder = sortMap == null
                ? originalVectors
                : getVectorsInSortedOrder(field, sortMap, originalVectors);
            int numVectors = vectorsInSortedOrder.size();

            if (shouldBuildGraph(numVectors) == false) {
                writeMetaWithoutGraph(fieldInfo, numVectors);
            } else {
                boolean builtOnGpu = false;
                try {
                    CagraIndexParams cagraIndexParams = createCagraIndexParams(fieldInfo.getVectorSimilarityFunction(), numVectors, dims);
                    var resource = cuVSResourceManager.tryAcquire(numVectors, dims, CuVSMatrix.DataType.FLOAT, cagraIndexParams, "flush");
                    if (resource != null) {
                        try (var resourcesHolder = new ResourcesHolder(cuVSResourceManager, resource)) {
                            // Known cuVS limitation: CuVSMatrix.Builder isn't closeable, and the device builder allocates its
                            // GPU buffer when it's created, so if addVector or build fails after that, the buffer leaks.
                            CuVSMatrix dataset = wrapCuVSFailure("cuVS failed to copy the vectors to GPU", () -> {
                                var builder = CuVSMatrix.deviceBuilder(
                                    resourcesHolder.resources(),
                                    numVectors,
                                    dims,
                                    CuVSMatrix.DataType.FLOAT
                                );
                                for (var vector : vectorsInSortedOrder) {
                                    builder.addVector(vector);
                                }
                                return builder.build();
                            });
                            try (dataset) {
                                generateGpuGraphAndWriteMeta(resourcesHolder, fieldInfo, dataset, cagraIndexParams);
                            }
                        }
                        builtOnGpu = true;
                    } else {
                        logger.debug("GPU busy, building HNSW on CPU for [{}] vectors", numVectors);
                    }
                } catch (GPUGraphBuildException e) {
                    logCpuFallback(fieldInfo, numVectors, "flush", e);
                }
                if (builtOnGpu == false) {
                    // the GPU resource, if any, has been released by now
                    buildCpuGraphFromFloats(fieldInfo, FloatVectorValues.fromFloats(vectorsInSortedOrder, dims));
                }
            }
            var elapsed = System.nanoTime() - started;
            logger.debug("Flushed [{}] vectors in [{}ms]", numVectors, elapsed / 1_000_000.0);
        }
    }

    private List<float[]> getVectorsInSortedOrder(FieldWriter field, Sorter.DocMap sortMap, List<float[]> originalVectors)
        throws IOException {
        DocsWithFieldSet docsWithField = field.getDocsWithFieldSet();
        int[] ordMap = new int[docsWithField.cardinality()];
        DocsWithFieldSet newDocsWithField = new DocsWithFieldSet();
        KnnVectorsWriter.mapOldOrdToNewOrd(docsWithField, sortMap, null, ordMap, newDocsWithField);
        List<float[]> vectorsInSortedOrder = new ArrayList<>(ordMap.length);
        for (int oldOrd : ordMap) {
            vectorsInSortedOrder.add(originalVectors.get(oldOrd));
        }
        return vectorsInSortedOrder;
    }

    @Override
    public void finish() throws IOException {
        super.finish();
        if (meta != null) {
            // write end of fields marker
            meta.writeInt(-1);
            CodecUtil.writeFooter(meta);
        }
        if (vectorIndex != null) {
            CodecUtil.writeFooter(vectorIndex);
        }
    }

    @Override
    public long ramBytesUsed() {
        long total = SHALLOW_RAM_BYTES_USED;
        for (FieldWriter field : fields) {
            // the field tracks the delegate field usage
            total += field.ramBytesUsed();
        }
        return total;
    }

    private void generateGpuGraphAndWriteMeta(
        ResourcesHolder resourcesHolder,
        FieldInfo fieldInfo,
        CuVSMatrix dataset,
        CagraIndexParams cagraIndexParams
    ) throws IOException {
        try {
            long vectorIndexOffset = vectorIndex.getFilePointer();
            int[][] graphLevelNodeOffsets = new int[1][];
            final HnswGraph graph;
            CagraIndex index = wrapCuVSFailure(
                "cuVS failed to build the graph",
                () -> buildGPUIndex(resourcesHolder.resources(), cagraIndexParams, dataset, fieldInfo)
            );
            try {
                assert index != null : "GPU index should be built for field: " + fieldInfo.name;
                final CagraIndex builtIndex = index;
                // Getting the graph and copying it to host memory can still fall back to CPU, since nothing is written yet
                try (var deviceGraph = wrapCuVSFailure("cuVS failed to get the graph", builtIndex::getGraph)) {
                    var graphSize = deviceGraph.size() * deviceGraph.columns() * Integer.BYTES;
                    if (graphSize < DIRECT_COPY_THRESHOLD_IN_BYTES) {
                        // Graph is small enough to copy to host, allowing us to free GPU resources
                        // before the (relatively slow) disk write. Order matters: copy the graph,
                        // close the index (frees device memory), then release the resource to the
                        // pool so another thread can use it. Reversing this order causes a race:
                        // CagraIndex.close() calls cuvsCagraIndexDestroy using the CuVSResources
                        // context, which another thread may already be using if the resource was
                        // returned to the pool first.
                        try (var hostGraph = wrapCuVSFailure("cuVS failed to copy the graph to host memory", deviceGraph::toHost)) {
                            index.close();
                            index = null;
                            resourcesHolder.close();
                            graph = writeGraph(hostGraph, graphLevelNodeOffsets);
                        }
                    } else {
                        // Reads the graph from device memory while writing it, so a cuVS failure here can't fall back
                        // to CPU: part of the graph may already be written. It fails the flush or merge.
                        graph = writeGraph(deviceGraph, graphLevelNodeOffsets);
                    }
                }
            } finally {
                if (index != null) {
                    index.close();
                }
            }
            long vectorIndexLength = vectorIndex.getFilePointer() - vectorIndexOffset;
            writeMeta(fieldInfo, vectorIndexOffset, vectorIndexLength, (int) dataset.size(), graph, graphLevelNodeOffsets);
        } catch (IOException e) {
            throw e;
        } catch (Throwable t) {
            throw new IOException("Failed to write GPU index: ", t);
        }
    }

    /** Whether a segment of this size gets a graph; the same rule as {@link org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsWriter} */
    private boolean shouldBuildGraph(int numVectors) {
        int expectedVisitedNodes = HnswGraphSearcher.expectedVisitedNodes(tinySegmentsThreshold, numVectors);
        return numVectors > expectedVisitedNodes && expectedVisitedNodes > 0;
    }

    /** Writes a field without a graph: searches visit all of its vectors, as for a tiny segment written by Lucene */
    private void writeMetaWithoutGraph(FieldInfo fieldInfo, int numVectors) throws IOException {
        logger.debug("Skip building graph; [{}] vectors are below the graph threshold [{}]", numVectors, tinySegmentsThreshold);
        writeMeta(fieldInfo, vectorIndex.getFilePointer(), 0, numVectors, null, null);
    }

    private CagraIndex buildGPUIndex(
        CuVSResourceManager.ManagedCuVSResources cuVSResources,
        CagraIndexParams cagraIndexParams,
        CuVSMatrix dataset,
        FieldInfo fieldInfo
    ) throws Throwable {
        if (logger.isDebugEnabled()) {
            var algorithm = cagraIndexParams.getCagraGraphBuildAlgo();
            if (algorithm == CagraIndexParams.CagraGraphBuildAlgo.NN_DESCENT) {
                logger.debug(
                    "Building CAGRA graph: numVectors=[{}], dims=[{}], algorithm=[{}], similarity=[{}], "
                        + "graphDegree=[{}], intermediateGraphDegree=[{}], nnDescentIterations=[{}], dataType=[{}]",
                    dataset.size(),
                    dataset.columns(),
                    algorithm,
                    fieldInfo.getVectorSimilarityFunction(),
                    cagraIndexParams.getGraphDegree(),
                    cagraIndexParams.getIntermediateGraphDegree(),
                    cagraIndexParams.getNNDescentNumIterations(),
                    dataType
                );
            } else {
                // IVF_PQ algorithm
                var ivfPqIndexParams = cagraIndexParams.getCuVSIvfPqParams().getIndexParams();
                logger.debug(
                    "Building CAGRA graph: numVectors=[{}], dims=[{}], algorithm=[{}], similarity=[{}], "
                        + "graphDegree=[{}], intermediateGraphDegree=[{}], pqDim=[{}], pqBits=[{}], nLists=[{}], dataType=[{}]",
                    dataset.size(),
                    dataset.columns(),
                    algorithm,
                    fieldInfo.getVectorSimilarityFunction(),
                    cagraIndexParams.getGraphDegree(),
                    cagraIndexParams.getIntermediateGraphDegree(),
                    ivfPqIndexParams.getPqDim(),
                    ivfPqIndexParams.getPqBits(),
                    ivfPqIndexParams.getnLists(),
                    dataType
                );
            }
        }
        long startTime = System.nanoTime();
        var indexBuilder = CagraIndex.newBuilder(cuVSResources).withDataset(dataset).withIndexParams(cagraIndexParams);
        var index = indexBuilder.build();
        GPUSupport.incrementUsageCount();
        cuVSResourceManager.finishedComputation(cuVSResources);
        if (logger.isDebugEnabled()) {
            logger.debug("Carga index created in: {} ms; #num vectors: {}", (System.nanoTime() - startTime) / 1_000_000.0, dataset.size());
        }
        return index;
    }

    /**
     * Creates the CAGRA parameters for a graph of {@code numVectors} vectors. They come from cuVS, so a cuVS failure here
     * throws a {@link GPUGraphBuildException}, and the graph is built on CPU.
     */
    private CagraIndexParams createCagraIndexParams(VectorSimilarityFunction similarityFunction, int numVectors, int dims)
        throws IOException {
        return wrapCuVSFailure(
            "cuVS failed to create the CAGRA index parameters",
            () -> createCagraIndexParams(similarityFunction, numVectors, dims, M, beamWidth, dataType, totalDeviceMemory)
        );
    }

    /**
     * Translates the field's HNSW parameters to CAGRA parameters the way cuVS does, with
     * {@link CagraIndexParams#fromHnswParams}: cuVS chooses the graph degrees, the graph build algorithm (NN-descent for
     * smaller datasets, IVF-PQ for larger ones) and its parameters, such as the number of NN-descent iterations. The only
     * exception: if NN-descent would need more than the GPU's total memory, the graph is built with IVF-PQ, which needs much
     * less, rather than on CPU.
     *
     * @param m the HNSW {@code m} of the field
     * @param efConstruction the HNSW {@code ef_construction} of the field
     */
    static CagraIndexParams createCagraIndexParams(
        VectorSimilarityFunction similarityFunction,
        int numVectors,
        int dims,
        int m,
        int efConstruction,
        CuVSMatrix.DataType dataType,
        long totalDeviceMemory
    ) {
        CagraIndexParams.CuvsDistanceType distanceType = switch (similarityFunction) {
            case COSINE -> CagraIndexParams.CuvsDistanceType.CosineExpanded;
            case EUCLIDEAN -> CagraIndexParams.CuvsDistanceType.L2Expanded;
            case DOT_PRODUCT -> {
                if (dataType == CuVSMatrix.DataType.BYTE) {
                    yield CagraIndexParams.CuvsDistanceType.CosineExpanded;
                }
                yield CagraIndexParams.CuvsDistanceType.InnerProduct;
            }
            case MAXIMUM_INNER_PRODUCT -> {
                assert dataType != CuVSMatrix.DataType.BYTE;
                yield CagraIndexParams.CuvsDistanceType.InnerProduct;
            }
        };

        CagraIndexParams cuvsParams = CagraIndexParams.fromHnswParams(
            numVectors,
            dims,
            m,
            efConstruction,
            CagraIndexParams.HnswHeuristicType.SIMILAR_SEARCH_PERFORMANCE,
            distanceType
        );
        // CAGRA requires the intermediate graph degree to be larger than the graph degree, which cuVS's translation doesn't
        // guarantee for a small ef_construction
        long intermediateGraphDegree = Math.max(cuvsParams.getGraphDegree() + 1, cuvsParams.getIntermediateGraphDegree());
        var builder = new CagraIndexParams.Builder().withNumWriterThreads(1) // TODO: how many CPU threads we can use?
            .withMetric(distanceType)
            .withGraphDegree(cuvsParams.getGraphDegree())
            .withIntermediateGraphDegree(intermediateGraphDegree)
            .withVariableGraphDegreeFraction(cuvsParams.getVariableGraphDegreeFraction())
            .withGuaranteeConnectivity(cuvsParams.isGuaranteeConnectivity())
            .withCagraGraphBuildAlgo(cuvsParams.getCagraGraphBuildAlgo())
            .withNNDescentNumIterations(cuvsParams.getNNDescentNumIterations())
            .withCuVSIvfPqParams(cuvsParams.getCuVSIvfPqParams());

        if (cuvsParams.getCagraGraphBuildAlgo() == CagraIndexParams.CagraGraphBuildAlgo.NN_DESCENT && totalDeviceMemory > 0) {
            long requiredMemoryForNnDescent = CuVSResourceManager.estimateNNDescentMemory(numVectors, dims, dataType);
            if (requiredMemoryForNnDescent > totalDeviceMemory) {
                logger.debug(
                    "Using IVF_PQ algorithm due to insufficient GPU memory for NN_DESCENT; required [{}B] > total [{}B]",
                    requiredMemoryForNnDescent,
                    totalDeviceMemory
                );
                builder.withCagraGraphBuildAlgo(CagraIndexParams.CagraGraphBuildAlgo.IVF_PQ)
                    .withCuVSIvfPqParams(CuVSIvfPqParamsFactory.create(numVectors, dims, distanceType, efConstruction));
            }
        }
        return builder.build();
    }

    private HnswGraph writeGraph(CuVSMatrix cagraGraph, int[][] levelNodeOffsets) throws IOException {
        long startTime = System.nanoTime();

        int maxElementCount = (int) cagraGraph.size();
        int maxGraphDegree = (int) cagraGraph.columns();
        int[] neighbors = new int[maxGraphDegree];

        levelNodeOffsets[0] = new int[maxElementCount];
        // write the cagra graph to the Lucene vectorIndex file
        int[] scratch = new int[maxGraphDegree];
        for (int node = 0; node < maxElementCount; node++) {
            cagraGraph.getRow(node).toArray(neighbors);

            // write to the Lucene vectorIndex file
            long offsetStart = vectorIndex.getFilePointer();
            Arrays.sort(neighbors);
            int actualSize = 0;
            if (maxGraphDegree > 0) {
                scratch[0] = neighbors[0];
                actualSize = 1;
            }
            for (int i = 1; i < maxGraphDegree; i++) {
                assert neighbors[i] < maxElementCount : "node too large: " + neighbors[i] + ">=" + maxElementCount;
                if (neighbors[i - 1] == neighbors[i]) {
                    continue;
                }
                scratch[actualSize++] = neighbors[i] - neighbors[i - 1];
            }
            // Write the size after duplicates are removed
            vectorIndex.writeVInt(actualSize);
            vectorIndex.writeGroupVInts(scratch, actualSize);
            levelNodeOffsets[0][node] = Math.toIntExact(vectorIndex.getFilePointer() - offsetStart);
        }
        if (logger.isDebugEnabled()) {
            logger.debug("cagra_hnws index serialized to Lucene HNSW in: {} ms", (System.nanoTime() - startTime) / 1_000_000.0);
        }
        return createMockGraph(maxElementCount, maxGraphDegree);
    }

    private static HnswGraph createMockGraph(int elementCount, int graphDegree) {
        return new HnswGraph() {
            @Override
            public int nextNeighbor() {
                throw new UnsupportedOperationException("Not supported on a mock graph");
            }

            @Override
            public void seek(int level, int target) {
                throw new UnsupportedOperationException("Not supported on a mock graph");
            }

            @Override
            public int size() {
                return elementCount;
            }

            @Override
            public int numLevels() {
                return 1;
            }

            @Override
            public int maxConn() {
                return graphDegree;
            }

            @Override
            public int entryNode() {
                throw new UnsupportedOperationException("Not supported on a mock graph");
            }

            @Override
            public int neighborCount() {
                throw new UnsupportedOperationException("Not supported on a mock graph");
            }

            @Override
            public NodesIterator getNodesOnLevel(int level) {
                return new DenseNodesIterator(size());
            }
        };
    }

    private HnswGraph writeGraph(OnHeapHnswGraph graph, int[][] graphLevelNodeOffsets) throws IOException {
        int countOnLevel0 = graph.size();
        int[] scratch = new int[graph.maxConn() * 2];
        for (int level = 0; level < graph.numLevels(); level++) {
            NodesIterator nodesOnLevel = graph.getSortedNodes(level);
            int nodeOffsetId = 0;
            while (nodesOnLevel.hasNext()) {
                NeighborArray neighbors = graph.getNeighbors(level, nodesOnLevel.next());
                int size = neighbors.size();
                long offsetStart = vectorIndex.getFilePointer();
                int[] nnodes = neighbors.nodes();
                Arrays.sort(nnodes, 0, size);
                int actualSize = 0;
                if (size > 0) {
                    scratch[0] = nnodes[0];
                    actualSize = 1;
                }
                for (int i = 1; i < size; i++) {
                    assert nnodes[i] < countOnLevel0 : "node too large: " + nnodes[i] + ">=" + countOnLevel0;
                    if (nnodes[i - 1] == nnodes[i]) {
                        continue;
                    }
                    scratch[actualSize++] = nnodes[i] - nnodes[i - 1];
                }
                vectorIndex.writeVInt(actualSize);
                vectorIndex.writeGroupVInts(scratch, actualSize);
                graphLevelNodeOffsets[level][nodeOffsetId++] = Math.toIntExact(vectorIndex.getFilePointer() - offsetStart);
            }
        }
        return graph;
    }

    /**
     * Builds the graph on CPU from raw float vectors, when it can't be built on GPU: on flush, where they are all we have in
     * memory, and on merge when the flat format has no quantized vectors.
     */
    private void buildCpuGraphFromFloats(FieldInfo fieldInfo, FloatVectorValues vectors) throws IOException {
        var flatVectorsScorer = flatVectorWriter.getFlatVectorScorer();
        var scorerSupplier = flatVectorsScorer.getRandomVectorScorerSupplier(fieldInfo.getVectorSimilarityFunction(), vectors);
        writeCpuGraphAndMeta(fieldInfo, scorerSupplier, vectors.size());
    }

    /**
     * Builds the graph on CPU for a merge, when it can't be built on GPU: from the quantized vectors where the flat format has
     * them, as {@link org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsWriter} does, and from the raw float vectors otherwise.
     */
    private void buildCpuGraphFromMerge(FieldInfo fieldInfo) throws IOException {
        if (flatVectorsReader instanceof QuantizedVectorsReader quantizedVectorsReader) {
            try (var scorerSupplier = quantizedVectorsReader.getRandomVectorScorerSupplierForMerge(fieldInfo, segmentWriteState)) {
                if (scorerSupplier == null) {
                    throw new IllegalStateException("no quantized vectors for field [" + fieldInfo.name + "]");
                }
                writeCpuGraphAndMeta(fieldInfo, scorerSupplier, scorerSupplier.totalVectorCount());
            }
        } else {
            buildCpuGraphFromFloats(fieldInfo, flatVectorsReader.getFloatVectorValues(fieldInfo.name));
        }
    }

    private void writeCpuGraphAndMeta(FieldInfo fieldInfo, RandomVectorScorerSupplier scorerSupplier, int numVectors) throws IOException {
        var graphBuilder = HnswGraphBuilder.create(scorerSupplier, M, beamWidth, HnswGraphBuilder.randSeed, numVectors);
        OnHeapHnswGraph cpuGraph = graphBuilder.build(numVectors);

        long vectorIndexOffset = vectorIndex.getFilePointer();
        int[][] graphLevelNodeOffsets = new int[cpuGraph.numLevels()][];
        for (int level = 0; level < cpuGraph.numLevels(); level++) {
            graphLevelNodeOffsets[level] = new int[level == 0 ? numVectors : cpuGraph.getNodesOnLevel(level).size()];
        }
        HnswGraph graph = writeGraph(cpuGraph, graphLevelNodeOffsets);
        long vectorIndexLength = vectorIndex.getFilePointer() - vectorIndexOffset;
        writeMeta(fieldInfo, vectorIndexOffset, vectorIndexLength, numVectors, graph, graphLevelNodeOffsets);
    }

    @Override
    public IORunnable mergeOneField(FieldInfo fieldInfo, MergeState mergeState) throws IOException {
        flatVectorWriter.mergeOneFlatVectorField(fieldInfo, mergeState);
        return () -> {
            var started = System.nanoTime();
            try {
                // Lazily finish flat writer and open a reader for the written segment
                ensureFlatReaderOpen();
                // The merged raw/quantized vectors have already been written to the flat file by mergeOneFlatVectorField
                // (which applies mergeState.docMaps), so the flat reader returns them in final sorted document (ordinal) order.
                // We therefore read the merged vectors straight from the reader - either the mmap-backed IndexInput slice
                // (fast path) or, if the values are not off-heap, by iterating them (slow path) - without going through a
                // scorer supplier. Unlike flush(), we don't need to explicitly handle sorting here.
                assert fieldInfo.getVectorEncoding() == VectorEncoding.FLOAT32 : "GPU writer only supports FLOAT32 indexing";
                FloatVectorValues floatVectorValues = flatVectorsReader.getFloatVectorValues(fieldInfo.name);
                int numVectors = floatVectorValues.size();
                if (shouldBuildGraph(numVectors) == false) {
                    writeMetaWithoutGraph(fieldInfo, numVectors);
                } else {
                    try {
                        if (dataType == CuVSMatrix.DataType.FLOAT) {
                            // for float32 (hnsw) and bbq (bbq_hnsw) types, we send raw float vectors to GPU
                            mergeFloatVectorField(fieldInfo, mergeState, floatVectorValues, numVectors);
                        } else {
                            // During merging, we use quantized data, so we need to support byte[] too.
                            // That's how our current formats work: use floats during indexing, and quantized data to build a graph
                            // during merging.
                            assert dataType == CuVSMatrix.DataType.BYTE;
                            assert flatVectorsReader instanceof QuantizedVectorsReader;
                            BaseQuantizedByteVectorValues byteVectorValues = ((QuantizedVectorsReader) flatVectorsReader)
                                .getQuantizedVectorValues(fieldInfo.name);
                            mergeByteVectorField(fieldInfo, mergeState, byteVectorValues, numVectors);
                        }
                    } catch (GPUGraphBuildException e) {
                        // Unlike flush, merge waits for the GPU rather than building on CPU when it's busy. But if the GPU
                        // can't build the graph, for example because it doesn't have the memory for this merge, retrying
                        // would likely fail the same way, and a failed merge fails the engine. So build the graph on CPU.
                        logCpuFallback(fieldInfo, numVectors, "merge", e);
                        buildCpuGraphFromMerge(fieldInfo);
                    }
                }
                var elapsed = System.nanoTime() - started;
                logger.debug("Merged [{}] vectors in [{}ms]", numVectors, elapsed / 1_000_000.0);
            } catch (Throwable t) {
                throw new IOException("Failed to merge GPU index: ", t);
            }
        };
    }

    /**
     * Logs the original cuVS error, if any, at WARN rather than ERROR: the flush or merge still succeeds, with the graph built
     * on CPU, but it's much slower, and an error other than the GPU running out of memory may point at a bug or a faulty GPU.
     * The stack trace is only logged for a cuVS error; when the estimated memory exceeds the GPU total memory, the message
     * says it all.
     */
    private static void logCpuFallback(FieldInfo fieldInfo, int numVectors, String operation, GPUGraphBuildException e) {
        Throwable cause = e.getCause();
        Supplier<String> message = () -> Strings.format(
            "GPU graph build failed during [%s] for field [%s] with [%d] vectors: [%s]; building the graph on CPU instead",
            operation,
            fieldInfo.name,
            numVectors,
            cause == null ? e.getMessage() : Objects.requireNonNullElse(cause.getMessage(), cause.getClass().getName())
        );
        if (cause != null) {
            logger.warn(message, e);
        } else {
            logger.warn(message);
        }
    }

    @FunctionalInterface
    private interface CuVSCall<T> {
        T call() throws Throwable;
    }

    /**
     * Runs a cuVS call whose failure the writer recovers from by building the graph on CPU: any exception it throws is
     * wrapped in a {@link GPUGraphBuildException}, except an {@link IOException}, such as one reading the vectors, which
     * passes through, as do {@link Error}s.
     * <p>
     * cuVS reports native errors, out-of-memory ones included, as plain {@link RuntimeException}s, so all exceptions are
     * wrapped, programming errors such as an {@link ArrayIndexOutOfBoundsException} from a cuVS matrix builder included.
     * That's deliberate: the fallback is logged at WARN with the stack trace, and building the graph on CPU is better than
     * failing the flush or merge, which fails the engine.
     */
    private static <T> T wrapCuVSFailure(String message, CuVSCall<T> call) throws IOException {
        try {
            return call.call();
        } catch (IOException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new GPUGraphBuildException(message, t);
        }
    }

    private void mergeByteVectorField(
        FieldInfo fieldInfo,
        MergeState mergeState,
        BaseQuantizedByteVectorValues byteVectorValues,
        int numVectors
    ) throws IOException, InterruptedException {
        CagraIndexParams cagraIndexParams = createCagraIndexParams(
            fieldInfo.getVectorSimilarityFunction(),
            numVectors,
            fieldInfo.getVectorDimension()
        );

        IndexInput slice = byteVectorValues.getSlice();
        var input = slice == null ? null : FilterIndexInput.unwrap(slice);
        if (input instanceof MemorySegmentAccessInput memorySegmentAccessInput) {
            // Fast path: direct access to the mmapped merged quantized file.
            // for int8_hnsw, the raw vector data has extra 4-byte at the end of each vector to encode a correction constant
            int sourceRowPitch = fieldInfo.getVectorDimension() + 4;

            // The current (25.10) CuVS implementation of CAGRA index build has problems with strides;
            // the explicit copy removes them.
            // TODO: revert to directly pass data mapped with DatasetUtils.getInstance() to generateGpuGraphAndWriteMeta
            // when cuvs has fixed this problem
            int packedRowSize = fieldInfo.getVectorDimension();
            // Acquire the GPU resource first, before creating the potentially large
            // temporary memory-mapped copy. This bounds the number of concurrent temp
            // files to the number of GPU resources (MAX_RESOURCES), preventing the
            // page thrashing that occurs when many merge threads each create multi-GB
            // temp copies while waiting for a GPU slot.
            try (
                var resourcesHolder = new ResourcesHolder(
                    cuVSResourceManager,
                    cuVSResourceManager.acquire(numVectors, fieldInfo.getVectorDimension(), dataType, cagraIndexParams, "merge")
                );
                var packedSegmentHolder = getContiguousPackedMemorySegment(
                    memorySegmentAccessInput,
                    mergeState.segmentInfo.dir,
                    mergeState.segmentInfo.name,
                    numVectors,
                    sourceRowPitch,
                    packedRowSize
                );
                var dataset = DatasetUtilsImpl.fromMemorySegment(packedSegmentHolder.memorySegment(), numVectors, packedRowSize, dataType)
            ) {
                generateGpuGraphAndWriteMeta(resourcesHolder, fieldInfo, dataset, cagraIndexParams);
            }
        } else {
            // Slow path: the merged quantized values are not mmap-backed, so build the dataset by iterating them.
            logger.info(
                () -> "Cannot mmap merged quantized vectors. Iterating values of type [" + byteVectorValues.getClass().getSimpleName() + "]"
            );

            // TODO: revert to CuVSMatrix.deviceBuilder when cuvs has fixed the multiple copies problem
            // Known cuVS limitation: CuVSMatrix.Builder isn't closeable, and the host builder allocates its buffer when it's
            // created, so if addVector or build fails after that, the buffer leaks.
            CuVSMatrix hostDataset = wrapCuVSFailure("cuVS failed to copy the vectors to host memory", () -> {
                final var builder = CuVSMatrix.hostBuilder(numVectors, fieldInfo.getVectorDimension(), dataType);
                final KnnVectorValues.DocIndexIterator iterator = byteVectorValues.iterator();
                for (int docV = iterator.nextDoc(); docV != NO_MORE_DOCS; docV = iterator.nextDoc()) {
                    builder.addVector(byteVectorValues.vectorValue(iterator.index()));
                }
                return builder.build();
            });

            try (
                var dataset = hostDataset;
                var resourcesHolder = new ResourcesHolder(
                    cuVSResourceManager,
                    cuVSResourceManager.acquire(numVectors, fieldInfo.getVectorDimension(), dataType, cagraIndexParams, "merge")
                )
            ) {
                generateGpuGraphAndWriteMeta(resourcesHolder, fieldInfo, dataset, cagraIndexParams);
            }
        }
    }

    private void mergeFloatVectorField(
        FieldInfo fieldInfo,
        MergeState mergeState,
        FloatVectorValues floatVectorValues,
        final int numVectors
    ) throws IOException, InterruptedException {
        CagraIndexParams cagraIndexParams = createCagraIndexParams(
            fieldInfo.getVectorSimilarityFunction(),
            numVectors,
            fieldInfo.getVectorDimension()
        );

        // bbq_hnsw's on_disk_rescore and on_disk_merge don't rule out the fast path: flatVectorsReader is opened with the
        // merge context, for which the raw format never uses direct I/O, so the merged raw vectors are mmapped. They were
        // also written through the page cache (ES93BinaryQuantizedVectorsFormat#withBufferedMergeWrites), so this read is warm
        IndexInput slice = floatVectorValues instanceof HasIndexSlice hasIndexSlice ? hasIndexSlice.getSlice() : null;
        var input = slice == null ? null : FilterIndexInput.unwrap(slice);
        if (input instanceof MemorySegmentAccessInput memorySegmentAccessInput) {
            // Fast path, possible direct access to mmapped file.
            // Acquire the GPU resource first to limit concurrent temp file creation
            // (see mergeByteVectorField for full rationale).
            try (
                var resourcesHolder = new ResourcesHolder(
                    cuVSResourceManager,
                    cuVSResourceManager.acquire(numVectors, fieldInfo.getVectorDimension(), dataType, cagraIndexParams, "merge")
                );
                var memorySegmentHolder = getContiguousMemorySegment(
                    memorySegmentAccessInput,
                    mergeState.segmentInfo.dir,
                    mergeState.segmentInfo.name
                );
                var dataset = DatasetUtils.getInstance()
                    .fromInput(memorySegmentHolder.memorySegment(), numVectors, fieldInfo.getVectorDimension(), dataType)
            ) {
                generateGpuGraphAndWriteMeta(resourcesHolder, fieldInfo, dataset, cagraIndexParams);
            }
        } else {
            // Slow path: the merged raw vectors are not mmap-backed, so build the dataset by iterating them.
            logger.info(
                () -> "Cannot mmap merged raw vectors. Iterating values of type [" + floatVectorValues.getClass().getSimpleName() + "]"
            );

            // TODO: revert to CuVSMatrix.deviceBuilder when cuvs has fixed the multiple copies problem
            // Known cuVS limitation: the host builder's buffer leaks if addVector or build fails, see mergeByteVectorField
            CuVSMatrix hostDataset = wrapCuVSFailure("cuVS failed to copy the vectors to host memory", () -> {
                var builder = CuVSMatrix.hostBuilder(numVectors, fieldInfo.getVectorDimension(), dataType);
                final KnnVectorValues.DocIndexIterator iterator = floatVectorValues.iterator();
                for (int docV = iterator.nextDoc(); docV != NO_MORE_DOCS; docV = iterator.nextDoc()) {
                    builder.addVector(floatVectorValues.vectorValue(iterator.index()));
                }
                return builder.build();
            });
            try (
                var dataset = hostDataset;
                var resourcesHolder = new ResourcesHolder(
                    cuVSResourceManager,
                    cuVSResourceManager.acquire(numVectors, fieldInfo.getVectorDimension(), dataType, cagraIndexParams, "merge")
                )
            ) {
                generateGpuGraphAndWriteMeta(resourcesHolder, fieldInfo, dataset, cagraIndexParams);
            }
        }
    }

    private void writeMeta(
        FieldInfo field,
        long vectorIndexOffset,
        long vectorIndexLength,
        int count,
        HnswGraph graph,
        int[][] graphLevelNodeOffsets
    ) throws IOException {
        meta.writeInt(field.number);
        meta.writeInt(field.getVectorEncoding().ordinal());
        meta.writeInt(distFuncToOrd(field.getVectorSimilarityFunction()));
        meta.writeVLong(vectorIndexOffset);
        meta.writeVLong(vectorIndexLength);
        meta.writeVInt(field.getVectorDimension());
        meta.writeInt(count);
        // write graph nodes on each level
        if (graph == null) {
            meta.writeVInt(M);
            meta.writeVInt(0);
        } else {
            meta.writeVInt(graph.maxConn());
            meta.writeVInt(graph.numLevels());
            long valueCount = 0;

            for (int level = 0; level < graph.numLevels(); level++) {
                NodesIterator nodesOnLevel = graph.getNodesOnLevel(level);
                valueCount += nodesOnLevel.size();
                if (level > 0) {
                    int[] nol = new int[nodesOnLevel.size()];
                    int numberConsumed = nodesOnLevel.consume(nol);
                    Arrays.sort(nol);
                    assert numberConsumed == nodesOnLevel.size();
                    meta.writeVInt(nol.length); // number of nodes on a level
                    for (int i = nodesOnLevel.size() - 1; i > 0; --i) {
                        nol[i] -= nol[i - 1];
                    }
                    for (int n : nol) {
                        assert n >= 0 : "delta encoding for nodes failed; expected nodes to be sorted";
                        meta.writeVInt(n);
                    }
                } else {
                    assert nodesOnLevel.size() == count : "Level 0 expects to have all nodes";
                }
            }
            long start = vectorIndex.getFilePointer();
            meta.writeLong(start);
            meta.writeVInt(LUCENE99_HNSW_DIRECT_MONOTONIC_BLOCK_SHIFT);
            final DirectMonotonicWriter memoryOffsetsWriter = DirectMonotonicWriter.getInstance(
                meta,
                vectorIndex,
                valueCount,
                LUCENE99_HNSW_DIRECT_MONOTONIC_BLOCK_SHIFT
            );
            long cumulativeOffsetSum = 0;
            for (int[] levelOffsets : graphLevelNodeOffsets) {
                for (int v : levelOffsets) {
                    memoryOffsetsWriter.add(cumulativeOffsetSum);
                    cumulativeOffsetSum += v;
                }
            }
            memoryOffsetsWriter.finish();
            meta.writeLong(vectorIndex.getFilePointer() - start);
        }
    }

    @Override
    public void close() throws IOException {
        if (isFlatWriterClosed()) {
            IOUtils.close(meta, vectorIndex, flatVectorsReader);
        } else {
            IOUtils.close(meta, vectorIndex, flatVectorWriter, flatVectorsReader);
        }
    }

    static int distFuncToOrd(VectorSimilarityFunction func) {
        for (int i = 0; i < SIMILARITY_FUNCTIONS.size(); i++) {
            if (SIMILARITY_FUNCTIONS.get(i).equals(func)) {
                return (byte) i;
            }
        }
        throw new IllegalArgumentException("invalid distance function: " + func);
    }

    private static class FieldWriter extends KnnFieldVectorsWriter<float[]> {
        private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(FieldWriter.class);

        private final FieldInfo fieldInfo;
        private int lastDocID = -1;
        private final FlatFieldVectorsWriter<float[]> flatFieldVectorsWriter;

        FieldWriter(FlatFieldVectorsWriter<float[]> flatFieldVectorsWriter, FieldInfo fieldInfo) {
            this.fieldInfo = fieldInfo;
            this.flatFieldVectorsWriter = Objects.requireNonNull(flatFieldVectorsWriter);
        }

        @Override
        public void addValue(int docID, float[] vectorValue) throws IOException {
            if (docID == lastDocID) {
                throw new IllegalArgumentException(
                    "VectorValuesField \""
                        + fieldInfo.name
                        + "\" appears more than once in this document (only one value is allowed per field)"
                );
            }
            flatFieldVectorsWriter.addValue(docID, vectorValue);
            lastDocID = docID;
        }

        @Override
        public float[] copyValue(float[] vectorValue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long ramBytesUsed() {
            return SHALLOW_SIZE + flatFieldVectorsWriter.ramBytesUsed();
        }

        public DocsWithFieldSet getDocsWithFieldSet() {
            return flatFieldVectorsWriter.getDocsWithFieldSet();
        }
    }
}
