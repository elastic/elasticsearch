/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.analytics.mapper;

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

    /** The fields of a {@code tdigest} value, for an {@link ObjectFieldSink}. */
    public static final ObjectField CENTROIDS = new ObjectField(TDigestParser.CENTROIDS_NAME, 0);
    public static final ObjectField COUNTS = new ObjectField(TDigestParser.COUNTS_NAME, 1);
    public static final ObjectField SUM = new ObjectField(TDigestParser.SUM_FIELD_NAME, 2);
    public static final ObjectField MIN = new ObjectField(TDigestParser.MIN_FIELD_NAME, 3);
    public static final ObjectField MAX = new ObjectField(TDigestParser.MAX_FIELD_NAME, 4);

    /**
     * Writes the centroids of a {@code tdigest} value to {@code sink}: the mean of each of the {@code centroids} centroids as
     * the raw bits of a double ({@link Double#doubleToRawLongBits}), in increasing order, and its count.
     */
    public static void write(ObjectFieldSink sink, long[] meanBits, long[] counts, int centroids) {
        sink.doubleArrayField(CENTROIDS, meanBits, centroids);
        sink.longArrayField(COUNTS, counts, centroids);
    }

    // The sum, the minimum and the maximum are optional, so each is written on its own

    /** Writes the sum of the values of a {@code tdigest} value to {@code sink}. */
    public static void writeSum(ObjectFieldSink sink, double sum) {
        sink.doubleField(SUM, sum);
    }

    /** Writes the smallest value of a {@code tdigest} value to {@code sink}. */
    public static void writeMin(ObjectFieldSink sink, double min) {
        sink.doubleField(MIN, min);
    }

    /** Writes the largest value of a {@code tdigest} value to {@code sink}. */
    public static void writeMax(ObjectFieldSink sink, double max) {
        sink.doubleField(MAX, max);
    }
}
