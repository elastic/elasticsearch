/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.analytics.mapper;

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
}
