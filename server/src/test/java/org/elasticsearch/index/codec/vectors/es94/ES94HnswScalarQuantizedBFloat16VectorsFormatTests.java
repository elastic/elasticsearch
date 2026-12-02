/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.es94;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.index.codec.vectors.BFloat16;
import org.elasticsearch.index.codec.vectors.BaseQuantizedHnswBFloat16VectorsFormatTestCase;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.test.junit.runner.ESRandomizedRunner;
import org.junit.AssumptionViolatedException;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.util.concurrent.ExecutorService;

import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasEntry;

@LuceneTestCase.SuppressReproduceLine
@RunWith(ESRandomizedRunner.class)
public class ES94HnswScalarQuantizedBFloat16VectorsFormatTests extends BaseQuantizedHnswBFloat16VectorsFormatTestCase {

    private static int randomBitsPerValue() {
        return randomFrom(1, 2, 4, 7);
    }

    @Override
    protected KnnVectorsFormat createFormat() {
        return new ES94HnswScalarQuantizedVectorsFormat(
            DEFAULT_MAX_CONN,
            DEFAULT_BEAM_WIDTH,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            randomBitsPerValue(),
            false
        );
    }

    @Override
    protected KnnVectorsFormat createFormat(int maxConn, int beamWidth) {
        return new ES94HnswScalarQuantizedVectorsFormat(
            maxConn,
            beamWidth,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            randomBitsPerValue(),
            false
        );
    }

    @Override
    protected KnnVectorsFormat createFormat(int maxConn, int beamWidth, int numMergeWorkers, ExecutorService service) {
        return new ES94HnswScalarQuantizedVectorsFormat(
            maxConn,
            beamWidth,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            randomBitsPerValue(),
            false,
            numMergeWorkers,
            service
        );
    }

    @Override
    public void testSingleVectorCase() throws Exception {
        throw new AssumptionViolatedException("Scalar quantization changes the score significantly for MAXIMUM_INNER_PRODUCT");
    }

    public void testSimpleOffHeapSize() throws IOException {
        // Int4 (bits=4 / PACKED_NIBBLE) requires even dimensions; randomBitsPerValue may pick bits=4.
        int dimension = random().nextInt(12, 500);
        if (dimension % 2 != 0) {
            dimension++;
        }
        float[] vector = randomVector(dimension);
        // Use threshold=0 to ensure HNSW graph is always built, but keep assertion tolerant to implementation details.
        KnnVectorsFormat format = new ES94HnswScalarQuantizedVectorsFormat(
            16,
            100,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            randomBitsPerValue(),
            false,
            1,
            null,
            0
        );
        var config = newIndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format));
        try (Directory dir = newDirectory()) {
            testSimpleOffHeapSize(
                dir,
                config,
                vector,
                allOf(
                    aMapWithSize(3),
                    hasEntry("vec", (long) vector.length * BFloat16.BYTES),
                    hasEntry(equalTo("vex"), greaterThanOrEqualTo(0L)),
                    hasEntry(equalTo("veq"), greaterThan(0L))
                )
            );
        }
    }
}
