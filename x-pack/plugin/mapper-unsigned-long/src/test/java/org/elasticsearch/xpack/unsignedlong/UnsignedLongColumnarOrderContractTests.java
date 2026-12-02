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
import java.math.BigInteger;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class UnsignedLongColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    private static final BigInteger MAX_UNSIGNED_LONG = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final BigInteger MIN_UPPER_HALF = BigInteger.ONE.shiftLeft(63);

    // NOTE: values from 2^63 up are rebuilt through a BigInteger branch of the mapper. The values alternate between the halves, so
    // the first two distinct values are one of each, and the second is the maximum, which a repeated value then reuses.
    private static Scenario unsignedLongInBothHalves() {
        final AtomicInteger calls = new AtomicInteger();
        return scenario("unsigned_long", () -> {
            final int call = calls.getAndIncrement();
            if (call % 2 == 0) {
                return randomLongBetween(0, Long.MAX_VALUE);
            }
            return call == 1 ? MAX_UNSIGNED_LONG : MIN_UPPER_HALF.add(BigInteger.valueOf(randomLongBetween(0, Long.MAX_VALUE)));
        });
    }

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

    public void testUnsignedLongBothHalvesDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(unsignedLongInBothHalves(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongBothHalvesDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(unsignedLongInBothHalves(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongBothHalvesSequenceKeptDocument() throws IOException {
        assertSequenceKept(unsignedLongInBothHalves(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongBothHalvesSequenceKeptBatch() throws IOException {
        assertSequenceKept(unsignedLongInBothHalves(), IndexingStrategy.BATCH);
    }

    public void testUnsignedLongBothHalvesSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(unsignedLongInBothHalves(), IndexingStrategy.DOCUMENT);
    }

    public void testUnsignedLongBothHalvesSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(unsignedLongInBothHalves(), IndexingStrategy.BATCH);
    }
}
