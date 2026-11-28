/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.extras;

import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class MapperExtrasColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new MapperExtrasPlugin());
    }

    public void testMatchOnlyTextOrderKeptDocument() throws IOException {
        assertOrderKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextOrderKeptBatch() throws IOException {
        assertOrderKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextSequenceKeptDocument() throws IOException {
        assertSequenceKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextSequenceKeptBatch() throws IOException {
        assertSequenceKept(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(MapperExtrasColumnarNullContractTests.matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatOrderKeptDocument() throws IOException {
        assertOrderKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatOrderKeptBatch() throws IOException {
        assertOrderKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatSequenceKeptDocument() throws IOException {
        assertSequenceKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatSequenceKeptBatch() throws IOException {
        assertSequenceKept(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(MapperExtrasColumnarNullContractTests.scaledFloat(), IndexingStrategy.BATCH);
    }
}
