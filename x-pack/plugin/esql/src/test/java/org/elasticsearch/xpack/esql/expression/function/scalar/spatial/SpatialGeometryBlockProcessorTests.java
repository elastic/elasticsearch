/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.spatial;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;

import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.UNSPECIFIED;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Checks how {@link SpatialGeometryBlockProcessor} snaps geometries read from source to the Lucene encoding grid.
 */
public class SpatialGeometryBlockProcessorTests extends ESTestCase {
    private final SpatialGeometryBlockProcessor processor = new SpatialGeometryBlockProcessor(GEO, (geometry, parameter) -> geometry);

    public void testQuantizesToTheGrid() throws Exception {
        Geometry geometry = UNSPECIFIED.wkbToJtsGeometry(UNSPECIFIED.wktToWkb("LINESTRING (10.123456789 20.123456789, 11 21)"));
        Coordinate first = processor.quantize(geometry).getCoordinates()[0];
        long encoded = GEO.pointAsLong(10.123456789, 20.123456789);
        assertThat(first.x, equalTo(GEO.decodeX(encoded)));
        assertThat(first.y, equalTo(GEO.decodeY(encoded)));
    }

    /**
     * Source can hold a line across the dateline, with longitudes beyond 180 that the grid cannot encode. Those
     * coordinates are kept as they are, while the others are still snapped, so the function returns a result.
     */
    public void testKeepsCoordinatesOutsideTheGrid() throws Exception {
        BytesRef wkb = UNSPECIFIED.wktToWkb("LINESTRING (170.123456789 0.123456789, 190.123456789 0.123456789)");
        Coordinate[] coordinates = processor.quantize(UNSPECIFIED.wkbToJtsGeometry(wkb)).getCoordinates();
        long encoded = GEO.pointAsLong(170.123456789, 0.123456789);
        assertThat(coordinates[0].x, equalTo(GEO.decodeX(encoded)));
        assertThat(coordinates[0].y, equalTo(GEO.decodeY(encoded)));
        assertThat(coordinates[1].x, equalTo(190.123456789));
        assertThat(coordinates[1].y, equalTo(0.123456789));

        assertThat(processor.processSingleGeometry(wkb, 0), notNullValue());
    }
}
