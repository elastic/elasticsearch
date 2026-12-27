/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gpu.codec;

import com.nvidia.cuvs.CagraIndexParams;
import com.nvidia.cuvs.CuVSMatrix;

import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.gpu.CuVSGPUSupport;
import org.elasticsearch.test.ESTestCase;
import org.junit.BeforeClass;

import static java.util.Locale.ROOT;

/**
 * Tests the translation from Elasticsearch HNSW index parameters (m, ef_construction) to the CAGRA GPU build parameters,
 * using the production code path: {@link ES92GpuHnswVectorsWriter} gets them from cuVS
 * ({@link CagraIndexParams#fromHnswParams}), which needs the cuVS native library.
 */
public class CagraParameterTranslationTests extends ESTestCase {

    static {
        LogConfigurator.configureESLogging();
    }

    private static final int DEFAULT_NUM_VECTORS = 100_000;
    private static final int DEFAULT_DIMS = 1024;

    // Known GPU memory sizes
    private static final long L4_GPU_MEMORY = 24L * 1024 * 1024 * 1024; // 24 GB
    private static final long RTX_PRO_6000_GPU_MEMORY = 96L * 1024 * 1024 * 1024; // 96 GB

    @BeforeClass
    public static void checkGpuSupport() {
        assumeTrue("cuvs not supported", CuVSGPUSupport.instance().isSupported());
    }

    public void testDefaultParameters() {
        var params = translateAndBuild(16, 100);
        assertEquals(16, params.getGraphDegree());
        assertEquals(22, params.getIntermediateGraphDegree());
        assertEquals(CagraIndexParams.CagraGraphBuildAlgo.NN_DESCENT, params.getCagraGraphBuildAlgo());
        // 5 + ef_construction / 16 = 5 + 100 / 16 = 11
        assertEquals(11, params.getNNDescentNumIterations());
        assertEquals(1, params.getNumWriterThreads());
    }

    public void testUserParameters_m24_ef200() {
        var params = translateAndBuild(24, 200);
        assertEquals(24, params.getGraphDegree());
        assertEquals(42, params.getIntermediateGraphDegree());
        assertEquals(17, params.getNNDescentNumIterations());
    }

    public void testHighRecallParameters_m45_ef290() {
        var params = translateAndBuild(45, 290);
        assertEquals(45, params.getGraphDegree());
        assertEquals(95, params.getIntermediateGraphDegree());
        assertEquals(23, params.getNNDescentNumIterations());
    }

    public void testHighRecallParameters_m93_ef800() {
        var params = translateAndBuild(93, 800);
        assertEquals(93, params.getGraphDegree());
        assertEquals(383, params.getIntermediateGraphDegree());
        assertEquals(55, params.getNNDescentNumIterations());
    }

    public void testNNDescentIterationsFollowEfConstruction() {
        for (int efConstruction : new int[] { 32, 100, 200, 400, 800 }) {
            var params = translateAndBuild(16, efConstruction);
            assertEquals("ef_construction=" + efConstruction, 5 + efConstruction / 16, params.getNNDescentNumIterations());
        }
    }

    public void testIntermediateGraphDegreeIsLargerThanGraphDegree() {
        // cuVS translates a small ef_construction to an intermediate graph degree equal to the graph degree
        var params = translateAndBuild(16, 10);
        assertEquals(16, params.getGraphDegree());
        assertEquals(17, params.getIntermediateGraphDegree());
    }

    public void testDotProductSimilarity() {
        var params = translateAndBuild(24, 200, VectorSimilarityFunction.DOT_PRODUCT, CuVSMatrix.DataType.FLOAT);
        assertEquals(CagraIndexParams.CuvsDistanceType.InnerProduct, params.getCuvsDistanceType());
    }

    public void testCosineSimilarity() {
        var params = translateAndBuild(24, 200, VectorSimilarityFunction.COSINE, CuVSMatrix.DataType.FLOAT);
        assertEquals(CagraIndexParams.CuvsDistanceType.CosineExpanded, params.getCuvsDistanceType());
    }

    public void testEuclideanSimilarity() {
        var params = translateAndBuild(24, 200, VectorSimilarityFunction.EUCLIDEAN, CuVSMatrix.DataType.FLOAT);
        assertEquals(CagraIndexParams.CuvsDistanceType.L2Expanded, params.getCuvsDistanceType());
    }

    public void testInt8DotProductUsesCosine() {
        var params = translateAndBuild(24, 200, VectorSimilarityFunction.DOT_PRODUCT, CuVSMatrix.DataType.BYTE);
        assertEquals(CagraIndexParams.CuvsDistanceType.CosineExpanded, params.getCuvsDistanceType());
    }

    public void testAlgorithmSelection() {
        // cuVS builds with NN-descent below 1M vectors, and with IVF-PQ from 1M vectors, whatever the GPU memory
        for (long gpuMemory : new long[] { L4_GPU_MEMORY, RTX_PRO_6000_GPU_MEMORY }) {
            var params = translateAndBuild(24, 200, 999_999, 1024, gpuMemory);
            assertEquals(CagraIndexParams.CagraGraphBuildAlgo.NN_DESCENT, params.getCagraGraphBuildAlgo());

            var largeParams = translateAndBuild(24, 200, 1_000_000, 1024, gpuMemory);
            assertEquals(CagraIndexParams.CagraGraphBuildAlgo.IVF_PQ, largeParams.getCagraGraphBuildAlgo());
        }
    }

    public void testIvfPqParameters() {
        var params = translateAndBuild(24, 200, 4_000_000, 1024, L4_GPU_MEMORY);
        assertEquals(CagraIndexParams.CagraGraphBuildAlgo.IVF_PQ, params.getCagraGraphBuildAlgo());
        assertEquals(24, params.getGraphDegree());
        assertEquals(42, params.getIntermediateGraphDegree());
        // n_lists = 4M / 2000 = 2000; n_probes = round(2 + sqrt(2000) / 20 + ef_construction / 16) = round(2 + 2.24 + 12) = 16
        assertEquals(2000, params.getCuVSIvfPqParams().getIndexParams().getnLists());
        assertEquals(16, params.getCuVSIvfPqParams().getSearchParams().getnProbes());
    }

    public void testIvfPqWhenNNDescentDoesNotFitInGpuMemory() {
        long gpuMemory = 1024L * 1024 * 1024; // 1 GB
        long requiredMemory = CuVSResourceManager.estimateNNDescentMemory(500_000, 1024, CuVSMatrix.DataType.FLOAT);
        assertTrue("NN-descent should need more than the GPU memory: " + requiredMemory, requiredMemory > gpuMemory);

        var params = translateAndBuild(24, 200, 500_000, 1024, gpuMemory);
        assertEquals(CagraIndexParams.CagraGraphBuildAlgo.IVF_PQ, params.getCagraGraphBuildAlgo());
        assertEquals(24, params.getGraphDegree());
        assertEquals(42, params.getIntermediateGraphDegree());
    }

    public void testParameterTable() {
        int[][] hnswParams = {
            { 16, 100 },
            { 24, 200 },
            { 32, 200 },
            { 45, 290 },
            { 48, 400 },
            { 64, 400 },
            { 69, 532 },
            { 93, 528 },
            { 93, 800 },
            { 128, 800 }, };

        StringBuilder table = new StringBuilder();
        String header = String.format(
            ROOT,
            "%5s | %16s | %13s | %25s | %20s%n",
            "m",
            "ef_construction",
            "graphDegree",
            "intermediateGraphDegree",
            "nnDescentIterations"
        );
        table.append(header);
        table.append("-".repeat(header.length())).append("\n");
        for (int[] c : hnswParams) {
            int m = c[0];
            int ef = c[1];
            var params = translateAndBuild(m, ef);
            table.append(
                String.format(
                    ROOT,
                    "%5d | %16d | %13d | %25d | %20d%n",
                    m,
                    ef,
                    params.getGraphDegree(),
                    params.getIntermediateGraphDegree(),
                    params.getNNDescentNumIterations()
                )
            );
        }
        logger.info("HNSW -> CAGRA parameter translation:\n{}", table);
    }

    public void testAlgorithmSelectionTable() {
        int[][] hnswParams = { { 16, 100 }, { 24, 200 }, { 48, 400 }, { 93, 800 }, };
        int[] vectorCounts = { 100_000, 500_000, 1_000_000, 2_000_000, 3_000_000, 4_000_000, 5_000_000, 10_000_000 };
        int[] dimensions = { 768, 1024 };

        record GpuSpec(String name, long memory) {}
        GpuSpec[] gpus = { new GpuSpec("L4", L4_GPU_MEMORY), new GpuSpec("RTX PRO 6000", RTX_PRO_6000_GPU_MEMORY) };

        int colWidth = 15;
        String colFmt = " %-" + colWidth + "s |";

        for (GpuSpec gpu : gpus) {
            for (int dims : dimensions) {
                StringBuilder table = new StringBuilder();
                table.append(String.format(ROOT, "%12s |", "numVectors"));
                for (int[] hp : hnswParams) {
                    table.append(String.format(ROOT, colFmt, "m=" + hp[0] + " ef=" + hp[1]));
                }
                table.append("\n");
                int totalWidth = 13 + (colWidth + 3) * hnswParams.length;
                table.append("-".repeat(totalWidth)).append("\n");

                for (int numVectors : vectorCounts) {
                    table.append(String.format(ROOT, "%,12d |", numVectors));
                    for (int[] hp : hnswParams) {
                        var params = translateAndBuild(hp[0], hp[1], numVectors, dims, gpu.memory);
                        String algo = params.getCagraGraphBuildAlgo() == CagraIndexParams.CagraGraphBuildAlgo.NN_DESCENT
                            ? "NN_DESC"
                            : "IVF_PQ";
                        table.append(String.format(ROOT, colFmt, algo));
                    }
                    table.append("\n");
                }
                logger.info("Algorithm selection -- {} GPU, {} dims, FLOAT:\n{}", gpu.name, dims, table);
            }
        }
    }

    private static CagraIndexParams translateAndBuild(int m, int efConstruction) {
        return translateAndBuild(m, efConstruction, DEFAULT_NUM_VECTORS, DEFAULT_DIMS, L4_GPU_MEMORY);
    }

    private static CagraIndexParams translateAndBuild(
        int m,
        int efConstruction,
        VectorSimilarityFunction similarity,
        CuVSMatrix.DataType dataType
    ) {
        return translateAndBuild(m, efConstruction, similarity, dataType, DEFAULT_NUM_VECTORS, DEFAULT_DIMS, L4_GPU_MEMORY);
    }

    private static CagraIndexParams translateAndBuild(int m, int efConstruction, int numVectors, int dims, long gpuMemory) {
        return translateAndBuild(
            m,
            efConstruction,
            VectorSimilarityFunction.DOT_PRODUCT,
            CuVSMatrix.DataType.FLOAT,
            numVectors,
            dims,
            gpuMemory
        );
    }

    private static CagraIndexParams translateAndBuild(
        int m,
        int efConstruction,
        VectorSimilarityFunction similarity,
        CuVSMatrix.DataType dataType,
        int numVectors,
        int dims,
        long gpuMemory
    ) {
        return ES92GpuHnswVectorsWriter.createCagraIndexParams(similarity, numVectors, dims, m, efConstruction, dataType, gpuMemory);
    }
}
