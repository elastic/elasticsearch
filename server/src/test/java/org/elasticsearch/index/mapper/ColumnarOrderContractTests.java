/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.tests.util.LuceneTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class ColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    // The reconstructed _source returns the values of the field sorted, not in the order of the input, or without a repeated value.
    private static final String GEO_POINT_NOT_PRESERVED = "https://github.com/elastic/elasticsearch/issues/168074";
    private static final String RANGE_NOT_PRESERVED = "https://github.com/elastic/elasticsearch/issues/168072";

    private static final List<String> NUMBERS = List.of("long", "integer", "short", "byte", "double", "float", "half_float");
    // NOTE: a date, a date_nanos, a boolean and a geo_point do not map a column of arrays as a batch today, and a binary field is never
    // mapped as a batch. Their scenarios list the shapes that do execute as a batch, if any, and the BATCH tests are not required to
    // execute any other as a batch: they fall back to the rows of the batch and exercise batch indexing as soon as a mapper accepts
    // the column.
    private static final List<String> TYPES = concat(List.of("keyword", "text", "ip", "date", "date_nanos", "boolean", "binary"), NUMBERS);

    private interface Contract {
        void assertKept(Scenario scenario, IndexingStrategy strategy) throws IOException;
    }

    private static List<String> concat(List<String> first, List<String> second) {
        final List<String> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    private static Scenario scenario(String type) {
        return switch (type) {
            case "geo_point" -> ColumnarNullContractTests.geoPoint();
            case "integer_range", "long_range", "float_range", "double_range", "date_range", "ip_range" -> ColumnarNullContractTests.range(
                type
            );
            default -> ColumnarNullContractTests.plain(type);
        };
    }

    private void assertAllKept(List<String> types, IndexingStrategy strategy, Contract contract) throws IOException {
        final List<AssertionError> failures = new ArrayList<>();
        for (final String type : types) {
            try {
                contract.assertKept(scenario(type), strategy);
            } catch (AssertionError e) {
                failures.add(withContext(type, e));
            }
        }
        if (failures.isEmpty() == false) {
            throw aggregate(failures.size() + " of " + types.size() + " field types failed", failures);
        }
    }

    public void testOrderKeptDocument() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.DOCUMENT, this::assertOrderKept);
    }

    public void testOrderKeptBatch() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.BATCH, this::assertOrderKept);
    }

    public void testDuplicatesKeptDocument() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.DOCUMENT, this::assertDuplicatesKept);
    }

    public void testDuplicatesKeptBatch() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.BATCH, this::assertDuplicatesKept);
    }

    public void testSequenceKeptDocument() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.DOCUMENT, this::assertSequenceKept);
    }

    public void testSequenceKeptBatch() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.BATCH, this::assertSequenceKept);
    }

    public void testSequenceKeptAroundNullsDocument() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.DOCUMENT, this::assertSequenceKeptAroundNulls);
    }

    public void testSequenceKeptAroundNullsBatch() throws IOException {
        assertAllKept(TYPES, IndexingStrategy.BATCH, this::assertSequenceKeptAroundNulls);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointOrderKeptDocument() throws IOException {
        assertOrderKept(scenario("geo_point"), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointOrderKeptBatch() throws IOException {
        assertOrderKept(scenario("geo_point"), IndexingStrategy.BATCH);
    }

    public void testGeoPointDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(scenario("geo_point"), IndexingStrategy.DOCUMENT);
    }

    public void testGeoPointDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(scenario("geo_point"), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointSequenceKeptDocument() throws IOException {
        assertSequenceKept(scenario("geo_point"), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(scenario("geo_point"), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointSequenceKeptBatch() throws IOException {
        assertSequenceKept(scenario("geo_point"), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = GEO_POINT_NOT_PRESERVED)
    public void testGeoPointSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(scenario("geo_point"), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeOrderKeptDocument() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.DOCUMENT, this::assertOrderKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeOrderKeptBatch() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.BATCH, this::assertOrderKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeDuplicatesKeptDocument() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.DOCUMENT, this::assertDuplicatesKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeDuplicatesKeptBatch() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.BATCH, this::assertDuplicatesKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeSequenceKeptDocument() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.DOCUMENT, this::assertSequenceKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeSequenceKeptAroundNullsDocument() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.DOCUMENT, this::assertSequenceKeptAroundNulls);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeSequenceKeptBatch() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.BATCH, this::assertSequenceKept);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = RANGE_NOT_PRESERVED)
    public void testRangeSequenceKeptAroundNullsBatch() throws IOException {
        assertAllKept(ColumnarNullContractTests.RANGES, IndexingStrategy.BATCH, this::assertSequenceKeptAroundNulls);
    }
}
