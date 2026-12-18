/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceSchema;

/**
 * The columns of a {@code geo_point} field value in its object form, <code>{"lat": ..., "lon": ...}</code>, within a
 * {@link SourceSchema}. Writers that build source batches directly, rather than through XContent, use it to share one
 * definition of the layout the {@code geo_point} mapper parses.
 *
 * @param latColIdx the leaf holding the latitude
 * @param lonColIdx the leaf holding the longitude
 */
public record GeoPointEscfSchema(int latColIdx, int lonColIdx) {

    public static final String LAT_FIELD = "lat";
    public static final String LON_FIELD = "lon";

    /** The fields of a {@code geo_point} value, for an {@link ObjectFieldSink}. */
    public static final ObjectField LAT = new ObjectField(LAT_FIELD, 0);
    public static final ObjectField LON = new ObjectField(LON_FIELD, 1);

    /** Registers the fields of a {@code geo_point} value, see {@link SourceSchema#getSubSchema}. */
    public static final SourceSchema.SubSchemaFactory<GeoPointEscfSchema> FACTORY = (schema, parentIdx, name) -> {
        int point = schema.appendNonLeaf(name, parentIdx);
        int lat = schema.appendLeaf(LAT_FIELD, point);
        int lon = schema.appendLeaf(LON_FIELD, point);
        return new GeoPointEscfSchema(lat, lon);
    };

    /** Writes the fields of a {@code geo_point} value to {@code sink}. */
    public static void write(ObjectFieldSink sink, double lat, double lon) {
        sink.doubleField(LAT, lat);
        sink.doubleField(LON, lon);
    }
}
