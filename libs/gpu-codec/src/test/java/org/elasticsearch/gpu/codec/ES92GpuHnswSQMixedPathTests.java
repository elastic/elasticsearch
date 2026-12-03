/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gpu.codec;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.gpu.CuVSGPUSupport;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.test.junit.runner.ESRandomizedRunner;
import org.junit.BeforeClass;
import org.junit.runner.RunWith;

import java.util.Random;

import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.DEFAULT_BEAM_WIDTH;
import static org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat.DEFAULT_MAX_CONN;
import static org.elasticsearch.test.ESTestCase.randomFrom;

/**
 * Exercises the GPU SQ format with a resource manager that randomly fails {@code tryAcquire},
 * forcing a mix of GPU and CPU fallback paths across flush calls within the same index.
 * Requires a GPU — skipped on non-GPU nodes.
 */
@RunWith(ESRandomizedRunner.class)
@LuceneTestCase.SuppressReproduceLine
public class ES92GpuHnswSQMixedPathTests extends BaseKnnVectorsFormatTestCase {

    static {
        LogConfigurator.configureESLogging();
    }

    static Codec codec;

    @BeforeClass
    public static void beforeClass() {
        var gpuSupport = CuVSGPUSupport.instance();
        assumeTrue("cuvs not supported", gpuSupport.isSupported());
        codec = TestUtil.alwaysKnnVectorsFormat(
            new ES92GpuHnswSQVectorsFormat(
                () -> new ES92GpuHnswMixedPathTests.RandomlyFailingResourceManager(
                    CuVSResourceManager.pooling(),
                    new Random(random().nextLong())
                ),
                gpuSupport.getTotalGpuMemory(),
                DEFAULT_MAX_CONN,
                DEFAULT_BEAM_WIDTH,
                null,
                7,
                false
            )
        );
    }

    @Override
    protected Codec getCodec() {
        return codec;
    }

    @Override
    protected VectorSimilarityFunction randomSimilarity() {
        var randomGPUSupportedSimilarity = randomFrom(
            DenseVectorFieldMapper.VectorSimilarity.L2_NORM,
            DenseVectorFieldMapper.VectorSimilarity.COSINE,
            DenseVectorFieldMapper.VectorSimilarity.DOT_PRODUCT
        );
        return randomGPUSupportedSimilarity.vectorSimilarityFunction(IndexVersion.current(), DenseVectorFieldMapper.ElementType.FLOAT);
    }

    @Override
    protected VectorEncoding randomVectorEncoding() {
        return VectorEncoding.FLOAT32;
    }

    @Override
    public void testRandomBytes() {
        // No bytes support
    }

    @Override
    public void testSortedIndexBytes() {
        // No bytes support
    }

    @Override
    public void testByteVectorScorerIteration() {
        // No bytes support
    }

    @Override
    public void testEmptyByteVectorData() {
        // No bytes support
    }

    @Override
    public void testMergingWithDifferentByteKnnFields() {
        // No bytes support
    }

    @Override
    public void testMismatchedFields() {
        // No bytes support
    }

    @Override
    public void testWriterByteVectorRamEstimate() {
        // No bytes support
    }

    @Override
    protected boolean supportsFloatVectorFallback() {
        return false;
    }
}
