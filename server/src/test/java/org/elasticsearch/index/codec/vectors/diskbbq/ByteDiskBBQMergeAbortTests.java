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
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.cluster.KMeansByteVectorValues;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;

import java.util.function.Supplier;

/**
 * Merge abort over byte vectors. ESNext DiskBBQ is the only format that merges byte fields natively, so it is always
 * the format under test.
 */
public class ByteDiskBBQMergeAbortTests extends AbstractDiskBBQMergeAbortTestCase<byte[]> {

    @Override
    protected KnnVectorsFormat randomFormat() {
        return randomDiskBBQFormat(DenseVectorFieldMapper.ElementType.BYTE);
    }

    @Override
    protected Supplier<byte[]> randomVectorSupplier(int dims) {
        return () -> VectorTestUtils.randomByteVector(dims);
    }

    @Override
    protected IndexableField field(byte[] vector) {
        return new KnnByteVectorField(VECTOR_FIELD, vector, VectorSimilarityFunction.EUCLIDEAN);
    }

    @Override
    protected Class<?> valuesClass() {
        return KMeansByteVectorValues.class;
    }
}
