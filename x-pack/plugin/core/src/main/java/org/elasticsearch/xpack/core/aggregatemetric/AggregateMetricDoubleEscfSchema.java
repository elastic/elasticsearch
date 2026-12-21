/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.aggregatemetric;

import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceSchema;

/**
 * The columns of an {@code aggregate_metric_double} field value, <code>{"min": ..., "max": ..., "sum": ...,
 * "value_count": ...}</code>, within a {@link SourceSchema}. Writers that build source batches directly, rather than
 * through XContent, use it to share one definition of the layout the {@code aggregate_metric_double} mapper parses.
 *
 * <p>All four metrics are registered, whichever of them the field is mapped with. A value only writes the metrics its
 * field has; the others stay absent.
 */
public record AggregateMetricDoubleEscfSchema(int minColIdx, int maxColIdx, int sumColIdx, int valueCountColIdx) {

    public static final String MIN_FIELD = "min";
    public static final String MAX_FIELD = "max";
    public static final String SUM_FIELD = "sum";
    public static final String VALUE_COUNT_FIELD = "value_count";

    /** The fields of an {@code aggregate_metric_double} value, for an {@link ObjectFieldSink}. */
    public static final ObjectField MIN = new ObjectField(MIN_FIELD, 0);
    public static final ObjectField MAX = new ObjectField(MAX_FIELD, 1);
    public static final ObjectField SUM = new ObjectField(SUM_FIELD, 2);
    public static final ObjectField VALUE_COUNT = new ObjectField(VALUE_COUNT_FIELD, 3);

    /** Registers the fields of an {@code aggregate_metric_double} value, see {@link SourceSchema#getSubSchema}. */
    public static final SourceSchema.SubSchemaFactory<AggregateMetricDoubleEscfSchema> FACTORY = (schema, parentIdx, name) -> {
        int aggregate = schema.appendNonLeaf(name, parentIdx);
        int min = schema.appendLeaf(MIN_FIELD, aggregate);
        int max = schema.appendLeaf(MAX_FIELD, aggregate);
        int sum = schema.appendLeaf(SUM_FIELD, aggregate);
        int valueCount = schema.appendLeaf(VALUE_COUNT_FIELD, aggregate);
        return new AggregateMetricDoubleEscfSchema(min, max, sum, valueCount);
    };

    // A value only has the metrics its field is mapped with, so each metric is written on its own

    /** Writes the minimum of an {@code aggregate_metric_double} value to {@code sink}. */
    public static void writeMin(ObjectFieldSink sink, double min) {
        sink.doubleField(MIN, min);
    }

    /** Writes the maximum of an {@code aggregate_metric_double} value to {@code sink}. */
    public static void writeMax(ObjectFieldSink sink, double max) {
        sink.doubleField(MAX, max);
    }

    /** Writes the sum of an {@code aggregate_metric_double} value to {@code sink}. */
    public static void writeSum(ObjectFieldSink sink, double sum) {
        sink.doubleField(SUM, sum);
    }

    /** Writes the value count of an {@code aggregate_metric_double} value to {@code sink}. */
    public static void writeValueCount(ObjectFieldSink sink, long valueCount) {
        sink.longField(VALUE_COUNT, valueCount);
    }
}
