/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValues;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;

import java.util.function.Supplier;

/**
 * Merge abort over float vectors, with ESNext DiskBBQ or ESNext ASH as the format.
 */
public class FloatDiskBBQMergeAbortTests extends AbstractDiskBBQMergeAbortTestCase<float[]> {

    @Override
    protected KnnVectorsFormat randomFormat() {
        if (randomBoolean()) {
            return new ESNextDiskASHVectorsFormat(randomVectorsPerCluster(), randomCentroidsPerParentCluster(), null);
        }
        return randomDiskBBQFormat(DenseVectorFieldMapper.ElementType.FLOAT);
    }

    @Override
    protected Supplier<float[]> randomVectorSupplier(int dims) {
        return () -> VectorTestUtils.randomFloatVector(dims);
    }

    @Override
    protected IndexableField field(float[] vector) {
        return new KnnFloatVectorField(VECTOR_FIELD, vector, VectorSimilarityFunction.EUCLIDEAN);
    }

    @Override
    protected Class<?> valuesClass() {
        return KMeansFloatVectorValues.class;
    }
}
