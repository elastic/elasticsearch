/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;

/**
 * The wire value {@code INTO} sends to the destination for a column of a given {@link DataType}. The destination's mapper
 * only ever sees this value, so both the writer ({@link PageToEscfBatch}) and the planning-time mapping check
 * ({@link IntoMappingCheck}) key on it. Keeping the mapping from {@link DataType} in one place means a new type has to pick
 * a kind once, and both sides then agree on what it becomes.
 */
public enum IntoValueKind {
    /** A JSON long. */
    LONG,
    /** A JSON long holding a 32-bit value. */
    INT,
    /** A JSON double. */
    DOUBLE,
    /** An array of JSON doubles, one per dimension. */
    DENSE_VECTOR,
    /** A JSON boolean. */
    BOOLEAN,
    /** A JSON long holding a non-negative value. */
    UNSIGNED_LONG,
    /** A JSON string holding the column's value as is. */
    KEYWORD,
    /** A JSON object. */
    SOURCE,
    /** A JSON string holding the column's value formatted the way the ES|QL response formats it. */
    STRINGIFIED;

    /** The kind a column of {@code type} is written as. Throws for a type {@code INTO} cannot write. */
    public static IntoValueKind of(DataType type) {
        IntoValueKind kind = forType(type);
        if (kind == null) {
            throw EsqlIllegalArgumentException.illegalDataType(type);
        }
        return kind;
    }

    /** The kind a column of {@code type} is written as, or {@code null} for a type {@code INTO} cannot write. */
    @Nullable
    public static IntoValueKind forType(DataType type) {
        return switch (type) {
            case LONG, COUNTER_LONG -> LONG;
            case INTEGER, COUNTER_INTEGER -> INT;
            case DOUBLE, COUNTER_DOUBLE -> DOUBLE;
            case DENSE_VECTOR -> DENSE_VECTOR;
            case BOOLEAN -> BOOLEAN;
            case UNSIGNED_LONG -> UNSIGNED_LONG;
            case KEYWORD, TEXT, FLATTENED -> KEYWORD;
            case SOURCE -> SOURCE;
            case IP, VERSION, DATETIME, DATE_NANOS, GEO_POINT, GEO_SHAPE, CARTESIAN_POINT, CARTESIAN_SHAPE, GEOHASH, GEOTILE, GEOHEX,
                AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, DATE_RANGE, DOUBLE_RANGE, HISTOGRAM, TSID_DATA_TYPE -> STRINGIFIED;
            case UNSUPPORTED, NULL, BYTE, SHORT, HALF_FLOAT, FLOAT, SCALED_FLOAT, OBJECT, DOC_DATA_TYPE, PARTIAL_AGG, TIME_DURATION,
                DATE_PERIOD, TDIGEST, TIME_SERIES_METADATA_DATA_TYPE -> null;
        };
    }
}
