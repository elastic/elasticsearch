/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.spatial;

import org.apache.lucene.geo.Component2D;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.utils.StandardValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.BinarySpatialFunction.SpatialCrsType;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialRelatesFunction.SpatialRelations;

import java.io.IOException;
import java.nio.ByteOrder;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * An empty geometry is a null value in shape fields, so it indexes nothing. A spatial relation evaluated on an empty geometry read
 * from {@code _source} must therefore give null, as for a null geometry, rather than fail because there is nothing to relate.
 */
public class SpatialRelationsEmptyGeometryTests extends ESTestCase {

    private static final List<String> EMPTY_WKTS = List.of(
        "POINT EMPTY",
        "LINESTRING EMPTY",
        "POLYGON EMPTY",
        "MULTIPOINT EMPTY",
        "MULTILINESTRING EMPTY",
        "MULTIPOLYGON EMPTY",
        "GEOMETRYCOLLECTION EMPTY"
    );
    private static final String POLYGON = "POLYGON ((-10 -10, 10 -10, 10 10, -10 10, -10 -10))";

    private final BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();

    public void testEmptyGeometryGivesNull() throws IOException {
        int tested = 0;
        for (SpatialRelations relations : List.of(
            SpatialIntersects.GEO,
            SpatialIntersects.CARTESIAN,
            SpatialDisjoint.GEO,
            SpatialDisjoint.CARTESIAN,
            SpatialWithin.GEO,
            SpatialWithin.CARTESIAN,
            SpatialContains.GEO,
            SpatialContains.CARTESIAN
        )) {
            for (String empty : EMPTY_WKTS) {
                if (canBeEncodedAsWkb(empty) == false) {
                    continue;
                }
                assertNullWithConstant(relations, empty);
                assertNullWithSource(relations, empty);
                tested++;
            }
        }
        // the empty types that Lucene-backed shape fields now accept, and that ES|QL reads back as WKB, must be among those tested
        assertThat(tested, greaterThanOrEqualTo(8 * 2));
    }

    /** WKB has no encoding for some empty geometries, such as an empty point, so those cannot reach ES|QL from a shape field. */
    private static boolean canBeEncodedAsWkb(String wkt) {
        try {
            WellKnownBinary.toWKB(fromWkt(wkt), ByteOrder.LITTLE_ENDIAN);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    public void testNonEmptyGeometryIsStillEvaluated() throws IOException {
        for (SpatialRelations relations : List.of(SpatialIntersects.GEO, SpatialIntersects.CARTESIAN)) {
            try (BytesRefBlock left = wkbBlock("POINT (1 1)"); BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(1)) {
                relations.processSourceAndConstant(builder, 0, left, component(relations, POLYGON));
                try (BooleanBlock result = builder.build()) {
                    assertThat(result.getBoolean(0), equalTo(true));
                }
            }
        }
    }

    private void assertNullWithConstant(SpatialRelations relations, String emptyWkt) throws IOException {
        if (relations instanceof SpatialContains.SpatialRelationsContains) {
            return; // contains has no single-component constant path, only the source and source one below
        }
        try (BytesRefBlock left = wkbBlock(emptyWkt); BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(1)) {
            relations.processSourceAndConstant(builder, 0, left, component(relations, POLYGON));
            try (BooleanBlock result = builder.build()) {
                assertThat(emptyWkt, result.isNull(0), equalTo(true));
            }
        }
    }

    private void assertNullWithSource(SpatialRelations relations, String emptyWkt) throws IOException {
        try (
            BytesRefBlock left = wkbBlock(emptyWkt);
            BytesRefBlock right = wkbBlock(POLYGON);
            BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(1)
        ) {
            relations.processSourceAndSource(builder, 0, left, right);
            try (BooleanBlock result = builder.build()) {
                assertThat(emptyWkt, result.isNull(0), equalTo(true));
            }
        }
    }

    private static Component2D component(SpatialRelations relations, String wkt) {
        SpatialCrsType crsType = relations == SpatialIntersects.GEO
            || relations == SpatialDisjoint.GEO
            || relations == SpatialWithin.GEO
            || relations == SpatialContains.GEO ? SpatialCrsType.GEO : SpatialCrsType.CARTESIAN;
        return SpatialRelatesUtils.asLuceneComponent2D(crsType, fromWkt(wkt));
    }

    private BytesRefBlock wkbBlock(String wkt) {
        return blockFactory.newConstantBytesRefBlockWith(new BytesRef(WellKnownBinary.toWKB(fromWkt(wkt), ByteOrder.LITTLE_ENDIAN)), 1);
    }

    private static Geometry fromWkt(String wkt) {
        try {
            return WellKnownText.fromWKT(StandardValidator.instance(true), false, wkt);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
