/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.vectors.cluster;

import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.IORunnable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class FloatHierarchicalKMeansTests extends AbstractHierarchicalKMeansTestCase<float[]> {

    @Override
    protected void writeVectors(ClusteringVectorValues<float[]> values, IndexOutput out) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(values.dimension() * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int ord = 0; ord < values.size(); ord++) {
            buffer.asFloatBuffer().put(values.vectorValue(ord));
            out.writeBytes(buffer.array(), buffer.array().length);
        }
    }

    @Override
    protected ClusteringVectorValues<float[]> openOffHeap(IndexInput in, int numVectors, int dims, IORunnable abortCheck)
        throws IOException {
        return KMeansFloatVectorValues.build(in, null, numVectors, dims, abortCheck);
    }

    @Override
    protected CentroidOps<float[]> centroidOps() {
        return CentroidOps.FLOAT;
    }

    @Override
    protected ClusteringVectorValues<float[]> generateData(int nSamples, int nDims, int nClusters) {
        return KMeansTestData.generateFloatData(nSamples, nDims, nClusters);
    }

    @Override
    protected ClusteringVectorValues<float[]> wrapAsView(float[][] centroids, int dim) {
        return KMeansFloatVectorValues.build(Arrays.asList(centroids), null, dim);
    }

    @Override
    protected ClusteringVectorValues<float[]> generateFewDistinctData(int nVectors, int dims, int diffValues) {
        float[][] values = new float[diffValues][dims];
        for (int i = 0; i < diffValues; i++) {
            for (int j = 0; j < dims; j++) {
                values[i][j] = random().nextFloat();
            }
        }
        List<float[]> vectorList = new ArrayList<>(nVectors);
        for (int i = 0; i < nVectors; i++) {
            vectorList.add(values[random().nextInt(diffValues)]);
        }
        return KMeansFloatVectorValues.build(vectorList, null, dims);
    }
}
