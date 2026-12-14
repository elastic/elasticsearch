/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.codec.vectors.diskbbq.es97;

import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.test.ESTestCase;

import static org.elasticsearch.index.codec.vectors.diskbbq.es97.ClusterSizesTestFixture.assertClusterSizesAreLoaded;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class ES970DiskBBQVectorsWriterTests extends ESTestCase {

    static {
        LogConfigurator.configureESLogging();
    }

    public void testReadCentroidDataLoadsClusterSizesWithoutParents() throws Exception {
        assertClusterSizesAreLoaded(
            new ES970DiskBBQVectorsFormat(64, 16, null),
            VectorSimilarityFunction.EUCLIDEAN,
            256,
            centroidData -> assertThat(centroidData.centroids().size(), lessThanOrEqualTo(16))
        );
    }

    public void testReadCentroidDataLoadsClusterSizesWithParents() throws Exception {
        assertClusterSizesAreLoaded(
            new ES970DiskBBQVectorsFormat(64, 2, null),
            VectorSimilarityFunction.EUCLIDEAN,
            512,
            centroidData -> assertThat(centroidData.centroids().size(), greaterThan(2))
        );
    }
}
