/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.unsignedlong;

import org.elasticsearch.index.mapper.AbstractColumnarNullContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class UnsignedLongColumnarNullContractTests extends AbstractColumnarNullContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new UnsignedLongMapperPlugin());
    }

    // NOTE: unsigned_long does not implement batch indexing today, so the scenario lists no batched shape and the BATCH tests are not
    // required to execute as a batch. They exercise batch indexing as soon as the mapper accepts a column.
    private static Scenario unsignedLong() {
        return scenario("unsigned_long", () -> randomLongBetween(0, Long.MAX_VALUE));
    }

    public void testUnsignedLongExistsDocument() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongSourceModesAgreeDocument() throws IOException {
        assertSourceModesAgree(unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongSourceModesAgreeBatch() throws IOException {
        assertSourceModesAgree(unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongExistsBatch() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongSourceDocument() throws IOException {
        assertSourceDropsNullElements(unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongSourceBatch() throws IOException {
        assertSourceDropsNullElements(unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongRemainingValuesKeepTheirOrderDocument() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(unsignedLong(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongRemainingValuesKeepTheirOrderBatch() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(unsignedLong(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongNullValueReplacesNullDocument() throws IOException {
        final Scenario scenario = unsignedLong().withNullValue(9);
        assertExistsMatchesOnlyDocumentsWithValue(scenario, IndexingStrategy.DOCUMENT);
        assertSourceDropsNullElements(scenario, IndexingStrategy.DOCUMENT);
        assertSourceKeepsTheOrderOfTheRemainingValues(scenario, IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongNullValueReplacesNullBatch() throws IOException {
        final Scenario scenario = unsignedLong().withNullValue(9);
        assertExistsMatchesOnlyDocumentsWithValue(scenario, IndexingStrategy.BATCH);
        assertSourceDropsNullElements(scenario, IndexingStrategy.BATCH);
        assertSourceKeepsTheOrderOfTheRemainingValues(scenario, IndexingStrategy.BATCH);
    }
}
