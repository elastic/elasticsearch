/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.unsignedlong;

import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class UnsignedLongColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new UnsignedLongMapperPlugin());
    }

    public void testUnsignedLongOrderKeptDocument() throws IOException {
        assertOrderKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongOrderKeptBatch() throws IOException {
        assertOrderKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongSequenceKeptDocument() throws IOException {
        assertSequenceKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongSequenceKeptBatch() throws IOException {
        assertSequenceKept(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(UnsignedLongColumnarNullContractTests.unsignedLong(), IndexingStrategy.BATCH);
    }
}
