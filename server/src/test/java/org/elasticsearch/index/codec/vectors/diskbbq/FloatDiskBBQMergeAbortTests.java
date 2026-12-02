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
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.TopDocs;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.cluster.KMeansFloatVectorValues;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;

import java.io.IOException;
import java.util.List;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.greaterThan;

/**
 * Merge abort over float vectors.
 */
public class FloatDiskBBQMergeAbortTests extends AbstractDiskBBQMergeAbortTestCase<float[]> {

    @Override
    protected DenseVectorFieldMapper.ElementType elementType() {
        return DenseVectorFieldMapper.ElementType.FLOAT;
    }

    @Override
    protected KnnVectorsFormat randomFormat() {
        if (randomBoolean()) {
            return new ESNextDiskASHVectorsFormat(randomVectorsPerCluster(), randomCentroidsPerParentCluster(), null);
        }
        return super.randomFormat();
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

    @Override
    protected void assertSearchable(LeafReader leaf, List<float[]> vectors) throws IOException {
        assertEquals(vectors.size(), leaf.getFloatVectorValues(VECTOR_FIELD).size());
        TopDocs topDocs = leaf.searchNearestVectors(VECTOR_FIELD, vectors.get(0), 10, acceptAll(leaf), Integer.MAX_VALUE);
        assertThat(topDocs.scoreDocs.length, greaterThan(0));
    }
}
