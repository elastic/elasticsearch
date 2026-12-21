/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.analytics.mapper;

import java.util.Arrays;

/**
 * End-to-end tests for {@link HistogramFieldMapper} on the columnar batch-indexing path. The unit tests in
 * {@code HistogramFieldMapperColumnarCompatibilityTests} compare the batch mapper with the row mapper in one process.
 */
public class BatchBulkHistogramIT extends AbstractBatchBulkHistogramIT {

    @Override
    protected String fieldType() {
        return HistogramFieldMapper.CONTENT_TYPE;
    }

    /** A valid histogram of up to five centroids, possibly empty, with increasing values and non-negative counts. */
    @Override
    protected String randomHistogram() {
        final double[] values = new double[randomIntBetween(0, 5)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomDoubleBetween(-100, 100, true);
        }
        Arrays.sort(values);
        final long[] counts = new long[values.length];
        for (int i = 0; i < counts.length; i++) {
            counts[i] = randomLongBetween(0, 1000);
        }
        return "\"h\":{\"values\":" + Arrays.toString(values) + ",\"counts\":" + Arrays.toString(counts) + "}";
    }

    /** Decreasing values: well-formed as columns, so only the mapper can refuse it, and malformed for the row path. */
    @Override
    protected String malformedHistogram() {
        return "\"h\":{\"values\":[2.0,1.0],\"counts\":[1,1]}";
    }

    @Override
    protected String splitDottedHistogram() {
        return "\"h.values\":[1.0,2.0],\"h.counts\":[1,3]";
    }
}
