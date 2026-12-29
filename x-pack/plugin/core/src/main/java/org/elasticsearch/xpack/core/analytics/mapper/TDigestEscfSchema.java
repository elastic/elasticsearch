/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.analytics.mapper;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceSchema;

/**
 * The columns of a {@code tdigest} field value, <code>{"centroids": [...], "counts": [...], "sum": ..., "min": ...,
 * "max": ...}</code>, within a {@link SourceSchema}. Writers that build source batches directly, rather than through
 * XContent, use it to share one definition of the layout {@link TDigestParser} parses.
 *
 * <p>The sum, the minimum and the maximum are optional: a value that does not have one leaves it absent, and the parser
 * then works it out from the centroids. It cannot be written as a null, which the parser rejects.
 *
 * @param centroidsColIdx the leaf holding the array of centroids
 * @param countsColIdx the leaf holding the array of counts, one per centroid
 * @param sumColIdx the leaf holding the sum of the values
 * @param minColIdx the leaf holding the smallest value
 * @param maxColIdx the leaf holding the largest value
 */
public record TDigestEscfSchema(int centroidsColIdx, int countsColIdx, int sumColIdx, int minColIdx, int maxColIdx) {

    /** Registers the fields of a {@code tdigest} value, see {@link SourceSchema#getSubSchema}. */
    public static final SourceSchema.SubSchemaFactory<TDigestEscfSchema> FACTORY = (schema, parentIdx, name) -> {
        int digest = schema.appendNonLeaf(name, parentIdx);
        int centroids = schema.appendLeaf(TDigestParser.CENTROIDS_NAME, digest);
        int counts = schema.appendLeaf(TDigestParser.COUNTS_NAME, digest);
        int sum = schema.appendLeaf(TDigestParser.SUM_FIELD_NAME, digest);
        int min = schema.appendLeaf(TDigestParser.MIN_FIELD_NAME, digest);
        int max = schema.appendLeaf(TDigestParser.MAX_FIELD_NAME, digest);
        return new TDigestEscfSchema(centroids, counts, sum, min, max);
    };

    // The fields of a tdigest value, for an ObjectFieldSink
    private static final ObjectField CENTROIDS = new ObjectField(TDigestParser.CENTROIDS_NAME, 0);
    private static final ObjectField COUNTS = new ObjectField(TDigestParser.COUNTS_NAME, 1);
    private static final ObjectField SUM = new ObjectField(TDigestParser.SUM_FIELD_NAME, 2);
    private static final ObjectField MIN = new ObjectField(TDigestParser.MIN_FIELD_NAME, 3);
    private static final ObjectField MAX = new ObjectField(TDigestParser.MAX_FIELD_NAME, 4);

    /**
     * Writes {@code tdigest} values to an {@link ObjectFieldSink}, from the encoded centroids of a digest, see
     * {@link EncodedTDigest}. It reads the centroids from their bytes, with no object for each, and keeps the arrays that it
     * copies them to, so one writer serves the values of a writer of source batches, on one thread.
     */
    public static final class Writer {
        private final EncodedTDigest digest = new EncodedTDigest();
        private long[] meanBits = new long[16];
        private long[] counts = new long[16];

        /**
         * Writes a digest: its minimum, its maximum and the sum of its values, each unless it is {@code NaN}, which stands for
         * a digest that does not have it, and then its centroids and their counts.
         *
         * @param encodedCentroids the centroids of the digest, as {@link EncodedTDigest} encodes them. A digest without
         *     centroids is written with two empty arrays.
         */
        public void write(ObjectFieldSink sink, BytesRef encodedCentroids, double min, double max, double sum) {
            if (Double.isNaN(min) == false) {
                sink.doubleField(MIN, min);
            }
            if (Double.isNaN(max) == false) {
                sink.doubleField(MAX, max);
            }
            if (Double.isNaN(sum) == false) {
                sink.doubleField(SUM, sum);
            }
            digest.reset(encodedCentroids);
            int size = 0;
            EncodedTDigest.CentroidIterator centroid = digest.centroidIterator();
            while (centroid.next()) {
                if (size == meanBits.length) {
                    meanBits = ArrayUtil.grow(meanBits, size + 1);
                    counts = ArrayUtil.grow(counts, meanBits.length);
                }
                meanBits[size] = Double.doubleToRawLongBits(centroid.currentMean());
                counts[size] = centroid.currentCount();
                size++;
            }
            sink.doubleArrayField(CENTROIDS, meanBits, size);
            sink.longArrayField(COUNTS, counts, size);
        }
    }
}
