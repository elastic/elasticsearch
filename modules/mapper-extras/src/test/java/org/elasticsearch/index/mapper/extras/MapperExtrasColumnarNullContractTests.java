/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.extras;

import org.elasticsearch.index.mapper.AbstractColumnarNullContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

public class MapperExtrasColumnarNullContractTests extends AbstractColumnarNullContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new MapperExtrasPlugin());
    }

    private static Scenario matchOnlyText() {
        return scenario("match_only_text", () -> randomAlphaOfLengthBetween(1, 8)).withDefaultIndexSetting()
            .requireBatchFor(EnumSet.allOf(Shape.class));
    }

    // NOTE: scaled_float does not implement batch indexing today, so the scenario lists no batched shape and the BATCH tests are not
    // required to execute as a batch. They exercise batch indexing as soon as the mapper accepts a column.
    private static Scenario scaledFloat() {
        return scenario("scaled_float", () -> randomIntBetween(0, 1000) / 4.0).withParameters(Map.of("scaling_factor", 100));
    }

    public void testMatchOnlyTextExistsDocument() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextSourceModesAgreeDocument() throws IOException {
        assertSourceModesAgree(matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextSourceModesAgreeBatch() throws IOException {
        assertSourceModesAgree(matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextExistsBatch() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextExistsCountDocument() throws IOException {
        assertExistsCountAgreesWithHits(matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextExistsCountBatch() throws IOException {
        assertExistsCountAgreesWithHits(matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextSourceDocument() throws IOException {
        assertSourceDropsNullElements(matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextSourceBatch() throws IOException {
        assertSourceDropsNullElements(matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testMatchOnlyTextRemainingValuesKeepTheirOrderDocument() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(matchOnlyText(), IndexingStrategy.DOCUMENT);
    }

    public void testMatchOnlyTextRemainingValuesKeepTheirOrderBatch() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(matchOnlyText(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatExistsMatchesOnlyDocumentsWithValueDocument() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatSourceModesAgreeDocument() throws IOException {
        assertSourceModesAgree(scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatSourceModesAgreeBatch() throws IOException {
        assertSourceModesAgree(scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatExistsMatchesOnlyDocumentsWithValueBatch() throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatExistsCountAgreesWithHitsDocument() throws IOException {
        assertExistsCountAgreesWithHits(scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatExistsCountAgreesWithHitsBatch() throws IOException {
        assertExistsCountAgreesWithHits(scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatSourceDocument() throws IOException {
        assertSourceDropsNullElements(scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatSourceBatch() throws IOException {
        assertSourceDropsNullElements(scaledFloat(), IndexingStrategy.BATCH);
    }

    public void testScaledFloatNullValueReplacesNullDocument() throws IOException {
        final Scenario scenario = scaledFloat().withNullValue(0.5);
        assertExistsMatchesOnlyDocumentsWithValue(scenario, IndexingStrategy.DOCUMENT);
        assertSourceDropsNullElements(scenario, IndexingStrategy.DOCUMENT);
        assertSourceKeepsTheOrderOfTheRemainingValues(scenario, IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatNullValueReplacesNullBatch() throws IOException {
        final Scenario scenario = scaledFloat().withNullValue(0.5);
        assertExistsMatchesOnlyDocumentsWithValue(scenario, IndexingStrategy.BATCH);
        assertSourceDropsNullElements(scenario, IndexingStrategy.BATCH);
        assertSourceKeepsTheOrderOfTheRemainingValues(scenario, IndexingStrategy.BATCH);
    }

    public void testScaledFloatRemainingValuesKeepTheirOrderDocument() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(scaledFloat(), IndexingStrategy.DOCUMENT);
    }

    public void testScaledFloatRemainingValuesKeepTheirOrderBatch() throws IOException {
        assertSourceKeepsTheOrderOfTheRemainingValues(scaledFloat(), IndexingStrategy.BATCH);
    }
}
