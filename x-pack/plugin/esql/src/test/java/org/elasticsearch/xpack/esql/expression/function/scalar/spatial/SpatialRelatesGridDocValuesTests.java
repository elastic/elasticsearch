/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.spatial;

import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.geometry.utils.Geohash;
import org.elasticsearch.h3.H3;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;

import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHASH;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHEX;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOTILE;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code ST_INTERSECTS} and {@code ST_DISJOINT} of a {@code geo_point} read from doc values and a grid cell must honor the relation,
 * like the WKB path does.
 */
public class SpatialRelatesGridDocValuesTests extends ESTestCase {
    private static final double LON = 10.5;
    private static final double LAT = 20.25;
    private static final double OTHER_LON = -100.5;
    private static final double OTHER_LAT = -30.25;

    private static long ownCell(DataType gridType) {
        return cell(gridType, LON, LAT);
    }

    private static long otherCell(DataType gridType) {
        return cell(gridType, OTHER_LON, OTHER_LAT);
    }

    private static long cell(DataType gridType, double lon, double lat) {
        return switch (gridType) {
            case GEOHASH -> Geohash.longEncode(lon, lat, 3);
            case GEOTILE -> GeoTileUtils.longEncode(lon, lat, 4);
            case GEOHEX -> H3.geoToH3(lat, lon, 2);
            default -> throw new IllegalArgumentException("unsupported " + gridType);
        };
    }

    private static final DataType[] GRID_TYPES = { GEOHASH, GEOTILE, GEOHEX };

    private static boolean constantGrid(boolean disjoint, DataType gridType, long gridId) throws IOException {
        var factory = TestBlockFactory.getNonBreakingInstance();
        long encoded = GEO.pointAsLong(LON, LAT);
        try (
            LongBlock points = factory.newConstantLongBlockWith(encoded, 1);
            BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(1)
        ) {
            if (disjoint) {
                SpatialDisjoint.processGeoPointDocValuesAndConstantGrid(builder, 0, points, gridId, gridType);
            } else {
                SpatialIntersects.processGeoPointDocValuesAndConstantGrid(builder, 0, points, gridId, gridType);
            }
            try (BooleanBlock result = builder.build()) {
                return result.getBoolean(0);
            }
        }
    }

    private static boolean sourceGrid(boolean disjoint, DataType gridType, long gridId) throws IOException {
        var factory = TestBlockFactory.getNonBreakingInstance();
        long encoded = GEO.pointAsLong(LON, LAT);
        try (
            LongBlock points = factory.newConstantLongBlockWith(encoded, 1);
            LongBlock grids = factory.newConstantLongBlockWith(gridId, 1);
            BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(1)
        ) {
            if (disjoint) {
                SpatialDisjoint.processGeoPointDocValuesAndSourceGrid(builder, 0, points, grids, gridType);
            } else {
                SpatialIntersects.processGeoPointDocValuesAndSourceGrid(builder, 0, points, grids, gridType);
            }
            try (BooleanBlock result = builder.build()) {
                return result.getBoolean(0);
            }
        }
    }

    public void testIntersectsConstantGrid() throws IOException {
        for (DataType gridType : GRID_TYPES) {
            assertThat(gridType.toString(), constantGrid(false, gridType, ownCell(gridType)), equalTo(true));
            assertThat(gridType.toString(), constantGrid(false, gridType, otherCell(gridType)), equalTo(false));
        }
    }

    public void testDisjointConstantGrid() throws IOException {
        for (DataType gridType : GRID_TYPES) {
            assertThat(gridType.toString(), constantGrid(true, gridType, ownCell(gridType)), equalTo(false));
            assertThat(gridType.toString(), constantGrid(true, gridType, otherCell(gridType)), equalTo(true));
        }
    }

    public void testIntersectsSourceGrid() throws IOException {
        for (DataType gridType : GRID_TYPES) {
            assertThat(gridType.toString(), sourceGrid(false, gridType, ownCell(gridType)), equalTo(true));
            assertThat(gridType.toString(), sourceGrid(false, gridType, otherCell(gridType)), equalTo(false));
        }
    }

    public void testDisjointSourceGrid() throws IOException {
        for (DataType gridType : GRID_TYPES) {
            assertThat(gridType.toString(), sourceGrid(true, gridType, ownCell(gridType)), equalTo(false));
            assertThat(gridType.toString(), sourceGrid(true, gridType, otherCell(gridType)), equalTo(true));
        }
    }
}
