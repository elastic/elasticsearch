/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;

import java.io.IOException;

/**
 * The values of a long or date field in a reader, which tell a top N whether any of them can beat its bound.
 */
final class FieldValueRange {
    private FieldValueRange() {}

    /**
     * The smallest and largest value of {@code fieldType} in {@code reader}, or {@code null} if documents without a value could
     * beat a bound or the range is unknown.
     *
     * @param missingFirst whether documents without a value sort first
     */
    @Nullable
    static long[] of(IndexReader reader, MappedFieldType fieldType, boolean missingFirst) throws IOException {
        // An alias resolves to the field that holds the statistics
        String name = fieldType.name();
        long min;
        long max;
        // A segment reads its skipper before the points, as its blocks do. A whole shard reads the points first.
        boolean skipper = reader instanceof LeafReader leaf && leaf.getDocValuesSkipper(name) != null;
        if (skipper == false && fieldType.indexType().hasPoints()) {
            // Documents without a value beat any bound when they sort first
            if (missingFirst && PointValues.getDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            byte[] minPacked = PointValues.getMinPackedValue(reader, name);
            byte[] maxPacked = PointValues.getMaxPackedValue(reader, name);
            // Without points, no document has a value
            min = minPacked == null ? Long.MAX_VALUE : LongPoint.decodeDimension(minPacked, 0);
            max = maxPacked == null ? Long.MIN_VALUE : LongPoint.decodeDimension(maxPacked, 0);
        } else if (skipper || fieldType.indexType().hasDocValuesSkipper()) {
            if (missingFirst && DocValuesSkipper.globalDocCount(reader, name) != reader.maxDoc()) {
                return null;
            }
            // Unknown bounds come back as the widest range
            min = DocValuesSkipper.globalMinValue(reader, name);
            max = DocValuesSkipper.globalMaxValue(reader, name);
        } else {
            return null;
        }
        return new long[] { min, max };
    }
}
