/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The field types that INTO is tested with, shared by the unit tests and the integration tests so that both cover the same types.
 */
public final class IntoTestTypes {
    private IntoTestTypes() { /* static class */ }

    /** A field of the source index and of a strict destination, named after its type, and the value of the only document of the source. */
    public record TypeCase(DataType type, Map<String, Object> mapping, String value) {
        TypeCase(DataType type, String value) {
            this(type, type.esType(), value);
        }

        TypeCase(DataType type, String mappingType, String value) {
            this(type, Map.of("type", mappingType), value);
        }

        static TypeCase withParameters(DataType type, Map<String, Object> parameters, String value) {
            Map<String, Object> mapping = new LinkedHashMap<>();
            mapping.put("type", type.esType());
            mapping.putAll(parameters);
            return new TypeCase(type, mapping, value);
        }

        public String name() {
            return type.esType();
        }
    }

    public static final List<TypeCase> TYPES = List.of(
        new TypeCase(DataType.BOOLEAN, "true"),
        new TypeCase(DataType.BYTE, "1"),
        new TypeCase(DataType.SHORT, "2"),
        new TypeCase(DataType.INTEGER, "3"),
        new TypeCase(DataType.LONG, "4"),
        new TypeCase(DataType.UNSIGNED_LONG, "5"),
        new TypeCase(DataType.HALF_FLOAT, "1.5"),
        new TypeCase(DataType.FLOAT, "1.5"),
        new TypeCase(DataType.DOUBLE, "1.5"),
        TypeCase.withParameters(DataType.SCALED_FLOAT, Map.of("scaling_factor", 100), "1.5"),
        new TypeCase(DataType.KEYWORD, "\"hello\""),
        new TypeCase(DataType.TEXT, "\"hello world\""),
        new TypeCase(DataType.DATETIME, "\"2026-01-15T12:34:56.789Z\""),
        new TypeCase(DataType.DATE_NANOS, "\"2026-01-15T12:34:56.789123456Z\""),
        new TypeCase(DataType.DATE_RANGE, "{\"gte\": \"2026-01-15\", \"lte\": \"2026-01-16\"}"),
        new TypeCase(DataType.DOUBLE_RANGE, "{\"gte\": 1.5, \"lte\": 2.5}"),
        new TypeCase(DataType.IP, "\"192.168.1.1\""),
        new TypeCase(DataType.VERSION, "\"1.2.3\""),
        new TypeCase(DataType.GEO_POINT, "\"POINT(1 2)\""),
        new TypeCase(DataType.CARTESIAN_POINT, "point", "\"POINT(1 2)\""),
        new TypeCase(DataType.GEO_SHAPE, "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        new TypeCase(DataType.CARTESIAN_SHAPE, "shape", "\"POLYGON((0 0, 1 0, 1 1, 0 0))\""),
        TypeCase.withParameters(
            DataType.AGGREGATE_METRIC_DOUBLE,
            Map.of("metrics", List.of("min", "max", "sum", "value_count"), "default_metric", "max"),
            "{\"min\": 1.5, \"max\": 2.5, \"sum\": 4.0, \"value_count\": 2}"
        ),
        new TypeCase(DataType.HISTOGRAM, "{\"values\": [0.1, 0.5], \"counts\": [3, 7]}"),
        new TypeCase(DataType.EXPONENTIAL_HISTOGRAM, "{\"scale\": 0, \"positive\": {\"indices\": [0, 1], \"counts\": [1, 1]}}"),
        new TypeCase(DataType.TDIGEST, "{\"centroids\": [1.0, 2.0], \"counts\": [1, 2]}"),
        // The columnar index modes leave a dense_vector unindexed by default, which the batch path does not take
        TypeCase.withParameters(DataType.DENSE_VECTOR, Map.of("dims", 3, "index", true, "similarity", "cosine"), "[0.5, 1.5, 2.5]"),
        new TypeCase(DataType.FLATTENED, "{\"a\": \"b\"}")
    );

    /** The types whose mappers have no batch support yet, so that a columnar index indexes them through the row path. */
    // TODO: remove once the mappers of these types support batch indexing, https://github.com/elastic/elasticsearch/issues/169363
    public static final Set<DataType> WITHOUT_BATCH_SUPPORT = EnumSet.of(
        DataType.DATE_RANGE,
        DataType.DOUBLE_RANGE,
        DataType.AGGREGATE_METRIC_DOUBLE,
        DataType.TDIGEST,
        DataType.CARTESIAN_POINT,
        DataType.GEO_SHAPE,
        DataType.CARTESIAN_SHAPE
    );
}
