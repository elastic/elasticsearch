/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.vectors.cluster;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class FloatHierarchicalKMeansTests extends AbstractHierarchicalKMeansTestCase<float[]> {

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

    /**
     * Mostly duplicate vectors with a few scattered outliers collapse on every split. A retried split seeded on an
     * outlier must not be kept, otherwise each recursion level peels a handful of outliers into a tiny cluster.
     */
    public void testDuplicatesWithOutliersDoNotPeelTinyClusters() throws IOException {
        int nOutliers = 20;
        List<float[]> vectorList = new ArrayList<>(Collections.nCopies(500, new float[] { 0, 0 }));
        for (int i = 0; i < nOutliers; i++) {
            double angle = 2 * Math.PI * i / nOutliers;
            vectorList.add(new float[] { (float) (100 * Math.cos(angle)), (float) (100 * Math.sin(angle)) });
        }
        var vectors = KMeansFloatVectorValues.build(vectorList, null, 2);
        int targetSize = 64;

        var result = HierarchicalKMeans.ofSerial(CentroidOps.FLOAT, 2).cluster(vectors, targetSize);

        for (int count : result.result().clusterCounts()) {
            assertThat(count, greaterThanOrEqualTo(HierarchicalKMeans.minRetryChildSize(targetSize)));
        }
    }
}
