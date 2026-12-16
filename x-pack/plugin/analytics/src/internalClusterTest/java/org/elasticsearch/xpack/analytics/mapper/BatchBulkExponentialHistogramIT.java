/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.analytics.mapper;

import java.util.Arrays;

/**
 * End-to-end tests for {@link ExponentialHistogramFieldMapper} on the columnar batch-indexing path. The unit tests in
 * {@code ExponentialHistogramFieldMapperColumnarCompatibilityTests} compare the batch mapper with the row mapper in one process.
 */
public class BatchBulkExponentialHistogramIT extends AbstractBatchBulkHistogramIT {

    @Override
    protected String fieldType() {
        return ExponentialHistogramFieldMapper.CONTENT_TYPE;
    }

    /**
     * A valid histogram, possibly empty, with an optional zero bucket and up to five buckets on either side, in no particular order.
     * The sum, and the min together with the max, are provided at random, otherwise estimated by the mapper; a histogram without
     * buckets never provides them.
     */
    @Override
    protected String randomHistogram() {
        final StringBuilder histogram = new StringBuilder("\"h\":{\"scale\":").append(randomIntBetween(-5, 20));
        if (randomBoolean()) {
            histogram.append(",\"zero\":{\"threshold\":")
                .append(randomDoubleBetween(0, 1, true))
                .append(",\"count\":")
                .append(randomLongBetween(0, 1000))
                .append('}');
        }
        appendRandomBuckets(histogram, "positive");
        appendRandomBuckets(histogram, "negative");
        if (histogram.indexOf("\"counts\"") >= 0) {
            if (randomBoolean()) {
                histogram.append(",\"sum\":").append(randomDoubleBetween(-1000, 1000, true));
            }
            if (randomBoolean()) {
                final double min = randomDoubleBetween(-100, 100, true);
                histogram.append(",\"min\":").append(min).append(",\"max\":").append(min + randomDoubleBetween(0, 100, true));
            }
        }
        return histogram.append('}').toString();
    }

    /** Appends a {@code side} bucket object of up to five buckets with distinct indices and positive counts, or nothing. */
    private static void appendRandomBuckets(StringBuilder histogram, String side) {
        final int size = randomIntBetween(0, 5);
        if (size == 0) {
            return;
        }
        final long[] indices = randomSet(size, size, () -> randomLongBetween(-1000, 1000)).stream().mapToLong(Long::longValue).toArray();
        final long[] counts = new long[indices.length];
        for (int i = 0; i < counts.length; i++) {
            counts[i] = randomLongBetween(1, 1000);
        }
        histogram.append(",\"")
            .append(side)
            .append("\":{\"indices\":")
            .append(Arrays.toString(indices))
            .append(",\"counts\":")
            .append(Arrays.toString(counts))
            .append('}');
    }

    /**
     * An empty histogram with a non-zero sum: well-formed as columns and to {@link ExponentialHistogramParser}, so only the mapper's
     * own validation can refuse it, and malformed for the row path.
     */
    @Override
    protected String malformedHistogram() {
        return "\"h\":{\"scale\":0,\"sum\":1.0}";
    }

    @Override
    protected String splitDottedHistogram() {
        return "\"h.scale\":0,\"h.positive\":{\"indices\":[1],\"counts\":[1]}";
    }
}
