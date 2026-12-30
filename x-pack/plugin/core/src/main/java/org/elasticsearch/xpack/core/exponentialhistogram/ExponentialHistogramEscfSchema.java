/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.exponentialhistogram;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.exponentialhistogram.BucketIterator;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceSchema;

import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.BUCKET_COUNTS_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.BUCKET_INDICES_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.MAX_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.MIN_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.NEGATIVE_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.POSITIVE_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.SCALE_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.SUM_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.ZERO_COUNT_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.ZERO_FIELD;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent.ZERO_THRESHOLD_FIELD;

/**
 * The columns of an {@code exponential_histogram} field value, as {@link ExponentialHistogramXContent} writes it, within a
 * {@link SourceSchema}. Writers that build source batches directly, rather than through XContent, use it to share one
 * definition of the layout the {@code exponential_histogram} mapper parses.
 *
 * <p>The bucket indices and counts of each range are parallel arrays.
 */
public record ExponentialHistogramEscfSchema(
    int scaleColIdx,
    int zeroCountColIdx,
    int zeroThresholdColIdx,
    int negativeIndicesColIdx,
    int negativeCountsColIdx,
    int positiveIndicesColIdx,
    int positiveCountsColIdx,
    int sumColIdx,
    int minColIdx,
    int maxColIdx
) {

    /** Registers the fields of an {@code exponential_histogram} value, see {@link SourceSchema#getSubSchema}. */
    public static final SourceSchema.SubSchemaFactory<ExponentialHistogramEscfSchema> FACTORY = (schema, parentIdx, name) -> {
        int histogram = schema.appendNonLeaf(name, parentIdx);
        int scale = schema.appendLeaf(SCALE_FIELD, histogram);
        int zero = schema.appendNonLeaf(ZERO_FIELD, histogram);
        int zeroCount = schema.appendLeaf(ZERO_COUNT_FIELD, zero);
        int zeroThreshold = schema.appendLeaf(ZERO_THRESHOLD_FIELD, zero);
        int negative = schema.appendNonLeaf(NEGATIVE_FIELD, histogram);
        int negativeIndices = schema.appendLeaf(BUCKET_INDICES_FIELD, negative);
        int negativeCounts = schema.appendLeaf(BUCKET_COUNTS_FIELD, negative);
        int positive = schema.appendNonLeaf(POSITIVE_FIELD, histogram);
        int positiveIndices = schema.appendLeaf(BUCKET_INDICES_FIELD, positive);
        int positiveCounts = schema.appendLeaf(BUCKET_COUNTS_FIELD, positive);
        int sum = schema.appendLeaf(SUM_FIELD, histogram);
        int min = schema.appendLeaf(MIN_FIELD, histogram);
        int max = schema.appendLeaf(MAX_FIELD, histogram);
        return new ExponentialHistogramEscfSchema(
            scale,
            zeroCount,
            zeroThreshold,
            negativeIndices,
            negativeCounts,
            positiveIndices,
            positiveCounts,
            sum,
            min,
            max
        );
    };

    // The fields of an exponential_histogram value, for an ObjectFieldSink. The bucket fields have the same names for the
    // negative and the positive range, and an id each.
    private static final ObjectField SCALE = new ObjectField(SCALE_FIELD, 0);
    private static final ObjectField SUM = new ObjectField(SUM_FIELD, 1);
    private static final ObjectField MIN = new ObjectField(MIN_FIELD, 2);
    private static final ObjectField MAX = new ObjectField(MAX_FIELD, 3);
    private static final ObjectField ZERO = new ObjectField(ZERO_FIELD, 4);
    private static final ObjectField ZERO_COUNT = new ObjectField(ZERO_COUNT_FIELD, 5, ZERO);
    private static final ObjectField ZERO_THRESHOLD = new ObjectField(ZERO_THRESHOLD_FIELD, 6, ZERO);
    private static final ObjectField POSITIVE = new ObjectField(POSITIVE_FIELD, 7);
    private static final ObjectField POSITIVE_INDICES = new ObjectField(BUCKET_INDICES_FIELD, 8, POSITIVE);
    private static final ObjectField POSITIVE_COUNTS = new ObjectField(BUCKET_COUNTS_FIELD, 9, POSITIVE);
    private static final ObjectField NEGATIVE = new ObjectField(NEGATIVE_FIELD, 10);
    private static final ObjectField NEGATIVE_INDICES = new ObjectField(BUCKET_INDICES_FIELD, 11, NEGATIVE);
    private static final ObjectField NEGATIVE_COUNTS = new ObjectField(BUCKET_COUNTS_FIELD, 12, NEGATIVE);

    /**
     * Writes {@code exponential_histogram} values to an {@link ObjectFieldSink}, with the fields that
     * {@link ExponentialHistogramXContent#serialize} writes, and under the same conditions. It keeps the arrays that it copies
     * the buckets of a value to, so one writer serves the values of a writer of source batches, on one thread.
     */
    public static final class Writer {
        private long[] indices = new long[16];
        private long[] counts = new long[16];

        public void write(ObjectFieldSink sink, ExponentialHistogram histogram) {
            sink.longField(SCALE, histogram.scale());
            if (histogram.sum() != 0.0 || histogram.valueCount() > 0) {
                sink.doubleField(SUM, histogram.sum());
            }
            if (Double.isNaN(histogram.min()) == false) {
                sink.doubleField(MIN, histogram.min());
            }
            if (Double.isNaN(histogram.max()) == false) {
                sink.doubleField(MAX, histogram.max());
            }
            double zeroThreshold = histogram.zeroBucket().zeroThreshold();
            long zeroCount = histogram.zeroBucket().count();
            if (zeroCount != 0 || zeroThreshold != 0) {
                sink.startObject(ZERO);
                if (zeroCount != 0) {
                    sink.longField(ZERO_COUNT, zeroCount);
                }
                if (zeroThreshold != 0) {
                    sink.doubleField(ZERO_THRESHOLD, zeroThreshold);
                }
                sink.endObject();
            }
            writeBuckets(sink, POSITIVE, POSITIVE_INDICES, POSITIVE_COUNTS, histogram.positiveBuckets());
            writeBuckets(sink, NEGATIVE, NEGATIVE_INDICES, NEGATIVE_COUNTS, histogram.negativeBuckets());
        }

        private void writeBuckets(
            ObjectFieldSink sink,
            ObjectField range,
            ObjectField indicesField,
            ObjectField countsField,
            ExponentialHistogram.Buckets buckets
        ) {
            int size = 0;
            BucketIterator bucket = buckets.iterator();
            while (bucket.hasNext()) {
                if (size == indices.length) {
                    indices = ArrayUtil.grow(indices, size + 1);
                    counts = ArrayUtil.grow(counts, indices.length);
                }
                indices[size] = bucket.peekIndex();
                counts[size] = bucket.peekCount();
                size++;
                bucket.advance();
            }
            if (size == 0) {
                return;
            }
            sink.startObject(range);
            sink.longArrayField(indicesField, indices, size);
            sink.longArrayField(countsField, counts, size);
            sink.endObject();
        }
    }
}
