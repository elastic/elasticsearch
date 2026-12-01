/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.spatial.index.mapper;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.spatial.LocalStateSpatialPlugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class SpatialColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    // The reconstructed _source returns the values of a point field sorted.
    private static final String NOT_PRESERVED = "https://github.com/elastic/elasticsearch/issues/168073";

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new LocalStateSpatialPlugin());
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointOrderKeptDocument() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointOrderKeptBatch() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.BATCH);
    }

    public void testPointDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.DOCUMENT);
    }

    public void testPointDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointSequenceKeptDocument() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.point(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointSequenceKeptBatch() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.point(), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testPointSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.point(), IndexingStrategy.BATCH);
    }

    public void testGeoShapeOrderKeptDocument() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.DOCUMENT);
    }

    public void testGeoShapeOrderKeptBatch() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.BATCH);
    }

    public void testGeoShapeDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.DOCUMENT);
    }

    public void testGeoShapeDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.BATCH);
    }

    public void testGeoShapeSequenceKeptDocument() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.DOCUMENT);
    }

    public void testGeoShapeSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.DOCUMENT);
    }

    public void testGeoShapeSequenceKeptBatch() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.BATCH);
    }

    public void testGeoShapeSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.geoShape(), IndexingStrategy.BATCH);
    }

    public void testShapeOrderKeptDocument() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.DOCUMENT);
    }

    public void testShapeOrderKeptBatch() throws IOException {
        assertOrderKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.BATCH);
    }

    public void testShapeDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.DOCUMENT);
    }

    public void testShapeDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.BATCH);
    }

    public void testShapeSequenceKeptDocument() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.DOCUMENT);
    }

    public void testShapeSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.shape(), IndexingStrategy.DOCUMENT);
    }

    public void testShapeSequenceKeptBatch() throws IOException {
        assertSequenceKept(SpatialColumnarNullContractTests.shape(), IndexingStrategy.BATCH);
    }

    public void testShapeSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(SpatialColumnarNullContractTests.shape(), IndexingStrategy.BATCH);
    }
}
