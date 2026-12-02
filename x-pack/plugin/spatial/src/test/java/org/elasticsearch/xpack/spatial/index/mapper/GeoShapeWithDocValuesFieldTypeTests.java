/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.spatial.index.mapper;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.geo.GeoFormatterFactory;
import org.elasticsearch.common.geo.GeometryNormalizer;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.geo.SimpleVectorTileFormatter;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.Line;
import org.elasticsearch.geometry.LinearRing;
import org.elasticsearch.geometry.MultiLine;
import org.elasticsearch.geometry.MultiPoint;
import org.elasticsearch.geometry.MultiPolygon;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.Rectangle;
import org.elasticsearch.geometry.utils.StandardValidator;
import org.elasticsearch.geometry.utils.WellKnownBinary;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.FieldTypeTestCase;
import org.elasticsearch.index.mapper.GeoShapeIndexer;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.lucene.spatial.BinaryShapeDocValuesField;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.GeometryDocValueReader;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xpack.vectortile.SpatialGeometryFormatterExtension;
import org.elasticsearch.xpack.vectortile.feature.FeatureFactory;

import java.io.IOException;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GeoShapeWithDocValuesFieldTypeTests extends FieldTypeTestCase {

    public void testFetchSourceValue() throws Exception {
        final GeoFormatterFactory<Geometry> geoFormatterFactory = new GeoFormatterFactory<>(
            new SpatialGeometryFormatterExtension().getGeometryFormatterFactories()
        );
        final MappedFieldType mapper = new GeoShapeWithDocValuesFieldMapper.Builder(
            "field",
            IndexVersion.current(),
            null,
            false,
            false,
            geoFormatterFactory
        ).build(MapperBuilderContext.root(false, false)).fieldType();

        Map<String, Object> jsonLineString = Map.of("type", "LineString", "coordinates", List.of(List.of(42.0, 27.1), List.of(30.0, 50.0)));
        Map<String, Object> jsonPoint = Map.of("type", "Point", "coordinates", List.of(14.0, 15.0));
        Map<String, Object> jsonMalformed = Map.of("type", "Point", "coordinates", "foo");
        String wktLineString = "LINESTRING (42.0 27.1, 30.0 50.0)";
        String wktPoint = "POINT (14.0 15.0)";
        String wktMalformed = "POINT foo";
        byte[] wkbLine = WellKnownBinary.toWKB(
            WellKnownText.fromWKT(StandardValidator.NOOP, false, wktLineString),
            ByteOrder.LITTLE_ENDIAN
        );
        byte[] wkbPoint = WellKnownBinary.toWKB(WellKnownText.fromWKT(StandardValidator.NOOP, false, wktPoint), ByteOrder.LITTLE_ENDIAN);

        // Test a single shape in geojson format.
        Object sourceValue = jsonLineString;
        assertEquals(List.of(jsonLineString), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString), fetchSourceValue(mapper, sourceValue, "wkt"));
        List<?> wkb = fetchSourceValue(mapper, sourceValue, "wkb");
        assertThat(wkb.size(), equalTo(1));
        assertThat(wkb.get(0), equalTo(wkbLine));

        // Test a malformed single shape in geojson format
        sourceValue = jsonMalformed;
        assertEquals(List.of(), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(), fetchSourceValue(mapper, sourceValue, "wkt"));
        assertEquals(List.of(), fetchSourceValue(mapper, sourceValue, "wkb"));

        // Test a list of shapes in geojson format.
        sourceValue = List.of(jsonLineString, jsonPoint);
        assertEquals(List.of(jsonLineString, jsonPoint), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString, wktPoint), fetchSourceValue(mapper, sourceValue, "wkt"));
        wkb = fetchSourceValue(mapper, sourceValue, "wkb");
        assertThat(wkb.size(), equalTo(2));
        assertThat(wkb.get(0), equalTo(wkbLine));
        assertThat(wkb.get(1), equalTo(wkbPoint));

        // Test a list of shapes including one malformed in geojson format
        sourceValue = List.of(jsonLineString, jsonMalformed, jsonPoint);
        assertEquals(List.of(jsonLineString, jsonPoint), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString, wktPoint), fetchSourceValue(mapper, sourceValue, "wkt"));
        wkb = fetchSourceValue(mapper, sourceValue, "wkb");
        assertThat(wkb.size(), equalTo(2));
        assertThat(wkb.get(0), equalTo(wkbLine));
        assertThat(wkb.get(1), equalTo(wkbPoint));

        // Test a single shape in wkt format.
        sourceValue = wktLineString;
        assertEquals(List.of(jsonLineString), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString), fetchSourceValue(mapper, sourceValue, "wkt"));

        // Test a single malformed shape in wkt format
        sourceValue = wktMalformed;
        assertEquals(List.of(), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(), fetchSourceValue(mapper, sourceValue, "wkt"));

        // Test a list of shapes in wkt format.
        sourceValue = List.of(wktLineString, wktPoint);
        assertEquals(List.of(jsonLineString, jsonPoint), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString, wktPoint), fetchSourceValue(mapper, sourceValue, "wkt"));

        // Test a list of shapes including one malformed in wkt format
        sourceValue = List.of(wktLineString, wktMalformed, wktPoint);
        assertEquals(List.of(jsonLineString, jsonPoint), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktLineString, wktPoint), fetchSourceValue(mapper, sourceValue, "wkt"));
    }

    public void testFetchStoredValue() throws IOException {
        final GeoFormatterFactory<Geometry> geoFormatterFactory = new GeoFormatterFactory<>(
            new SpatialGeometryFormatterExtension().getGeometryFormatterFactories()
        );

        final MappedFieldType mapper = new GeoShapeWithDocValuesFieldMapper.Builder(
            "field",
            IndexVersion.current(),
            null,
            false,
            false,
            geoFormatterFactory
        ).setStored(true).build(MapperBuilderContext.root(randomBoolean(), false)).fieldType();

        Map<String, Object> jsonLineString = Map.of("type", "LineString", "coordinates", List.of(List.of(42.0, 27.1), List.of(30.0, 50.0)));
        Map<String, Object> jsonPoint = Map.of("type", "Point", "coordinates", List.of(14.0, 15.0));
        String wktLineString = "LINESTRING (42.0 27.1, 30.0 50.0)";
        String wktPoint = "POINT (14.0 15.0)";

        BytesRef wkbLineString = new BytesRef(
            WellKnownBinary.toWKB(new Line(new double[] { 42.0, 30.0 }, new double[] { 27.1, 50.0 }), ByteOrder.LITTLE_ENDIAN)
        );
        BytesRef wkbPoint = new BytesRef(WellKnownBinary.toWKB(new Point(14.0, 15.0), ByteOrder.LITTLE_ENDIAN));
        // Test a single shape in wkb format.
        List<Object> storedValues = List.of(wkbLineString);
        assertEquals(List.of(jsonLineString), fetchStoredValue(mapper, storedValues, null));
        assertEquals(List.of(wktLineString), fetchStoredValue(mapper, storedValues, "wkt"));
        List<?> wkb = fetchStoredValue(mapper, storedValues, "wkb");
        assertThat(wkb.size(), equalTo(1));
        assertThat(wkb.get(0), equalTo(wkbLineString.bytes));

        // Test a list of shapes in wkb format.
        storedValues = List.of(wkbLineString, wkbPoint);
        assertEquals(List.of(jsonLineString, jsonPoint), fetchStoredValue(mapper, storedValues, null));
        assertEquals(List.of(wktLineString, wktPoint), fetchStoredValue(mapper, storedValues, "wkt"));
        wkb = fetchStoredValue(mapper, storedValues, "wkb");
        assertThat(wkb.size(), equalTo(2));
        assertThat(wkb.get(0), equalTo(wkbLineString.bytes));
        assertThat(wkb.get(1), equalTo(wkbPoint.bytes));
    }

    public void testFetchVectorTile() throws IOException {
        fetchVectorTile(GeometryTestUtils.randomPoint());
        fetchVectorTile(GeometryTestUtils.randomMultiPoint(false));
        fetchVectorTile(GeometryTestUtils.randomRectangle());
        fetchVectorTile(GeometryTestUtils.randomLine(false));
        fetchVectorTile(GeometryTestUtils.randomMultiLine(false));
        fetchVectorTile(GeometryTestUtils.randomPolygon(false));
        fetchVectorTile(GeometryTestUtils.randomMultiPolygon(false));
    }

    private void fetchVectorTile(Geometry geometry) throws IOException {
        final MappedFieldType mapper = sourceVectorTileFieldType();
        final int z = randomIntBetween(1, 10);
        int x = randomIntBetween(0, (1 << z) - 1);
        int y = randomIntBetween(0, (1 << z) - 1);
        final StringBuilder mvtString = new StringBuilder("mvt(");
        mvtString.append(z).append("/").append(x).append("/").append(y);
        int extent = SimpleVectorTileFormatter.DEFAULT_EXTENT;
        int padPixels = SimpleVectorTileFormatter.DEFAULT_BUFFER_PIXELS;
        if (randomBoolean()) {
            extent = randomIntBetween(1 << 8, 1 << 14);
            mvtString.append(SimpleVectorTileFormatter.EXTENT_PREFIX).append(extent);
        }
        if (randomBoolean()) {
            padPixels = randomIntBetween(0, extent);
            mvtString.append(SimpleVectorTileFormatter.BUFFER_PREFIX).append(padPixels);
        }
        mvtString.append(")");
        final FeatureFactory featureFactory = new FeatureFactory(z, x, y, extent, padPixels);

        final List<?> sourceValue = fetchSourceValue(mapper, WellKnownText.toWKT(geometry), mvtString.toString());
        List<byte[]> features;
        try {
            features = featureFactory.getFeatures(normalize(geometry));
        } catch (IllegalArgumentException iae) {
            // if parsing fails means that we must be ignoring malformed values. In case of mvt might
            // happen that the geometry is out of range (close to the poles).
            features = List.of();
        }
        assertThat(features.size(), equalTo(sourceValue.size()));
        for (int i = 0; i < features.size(); i++) {
            assertThat(sourceValue.get(i), equalTo(features.get(i)));
        }
    }

    private Geometry normalize(Geometry geometry) {
        if (GeometryNormalizer.needsNormalize(Orientation.CCW, geometry)) {
            return GeometryNormalizer.apply(Orientation.CCW, geometry);
        } else {
            return geometry;
        }
    }

    public void testFetchSourcePolygonDateLine() throws Exception {
        assertFetchGeometry(
            "POLYGON((170 -10, -170 -10, -170 10, 170 10, 170 -10))",
            "MULTIPOLYGON (((180.0 -10.0, 180.0 10.0, 170.0 10.0, 170.0 -10.0, 180.0 -10.0)),"
                + "((-180.0 10.0, -180.0 -10.0, -170.0 -10.0, -170.0 10.0, -180.0 10.0)))",
            Map.of(
                "type",
                "MultiPolygon",
                "coordinates",
                List.of(
                    List.of(
                        List.of(
                            List.of(180.0, -10.0),
                            List.of(180.0, 10.0),
                            List.of(170.0, 10.0),
                            List.of(170.0, -10.0),
                            List.of(180.0, -10.0)
                        )
                    ),
                    List.of(
                        List.of(
                            List.of(-180.0, 10.0),
                            List.of(-180.0, -10.0),
                            List.of(-170.0, -10.0),
                            List.of(-170.0, 10.0),
                            List.of(-180.0, 10.0)
                        )
                    )
                )
            ),
            "MULTIPOLYGON (((180.0 -10.0, 180.0 10.0, 170.0 10.0, 170.0 -10.0, 180.0 -10.0)),"
                + "((-180.0 10.0, -180.0 -10.0, -170.0 -10.0, -170.0 10.0, -180.0 10.0)))"
        );
    }

    public void testFetchSourceEnvelope() throws Exception {
        assertFetchGeometry(
            "BBOX(-10, 10, 10, -10)",
            "BBOX (-10.0, 10.0, 10.0, -10.0)",
            Map.of("type", "Envelope", "coordinates", List.of(List.of(-10.0, 10.0), List.of(10.0, -10.0))),
            "POLYGON ((-10 -10, 10 -10, 10 10, -10 10, -10 -10)))"
        );
    }

    public void testFetchSourceEnvelopeDateLine() throws Exception {
        assertFetchGeometry(
            "BBOX(10, -10, 10, -10)",
            "BBOX (10.0, -10.0, 10.0, -10.0)",
            Map.of("type", "Envelope", "coordinates", List.of(List.of(10.0, 10.0), List.of(-10.0, -10.0))),
            "MULTIPOLYGON (((-180 -10, -10 -10, -10 10, -180 10, -180 -10)), ((10 -10, 180 -10, 180 10, 10 10, 10 -10)))"
        );
    }

    private void assertFetchGeometry(Object sourceValue, String wktValue, Map<String, Object> jsonValue, String mvtEquivalentAsWKT)
        throws Exception {
        assertFetchSourceGeometry(sourceValue, wktValue, jsonValue);
        assertFetchSourceMVT(sourceValue, mvtEquivalentAsWKT);
        assertFetchStoredGeometry(wktValue, jsonValue);
    }

    private void assertFetchSourceGeometry(Object sourceValue, String wktValue, Map<String, Object> jsonValue) throws IOException {
        final GeoFormatterFactory<Geometry> geoFormatterFactory = new GeoFormatterFactory<>(
            new SpatialGeometryFormatterExtension().getGeometryFormatterFactories()
        );
        final MappedFieldType mapper = new GeoShapeWithDocValuesFieldMapper.Builder(
            "field",
            IndexVersion.current(),
            null,
            false,
            false,
            geoFormatterFactory
        ).build(MapperBuilderContext.root(false, false)).fieldType();

        assertEquals(List.of(jsonValue), fetchSourceValue(mapper, sourceValue, null));
        assertEquals(List.of(wktValue), fetchSourceValue(mapper, sourceValue, "wkt"));
    }

    private void assertFetchStoredGeometry(String wktValue, Map<String, Object> jsonValue) throws Exception {
        final GeoFormatterFactory<Geometry> geoFormatterFactory = new GeoFormatterFactory<>(
            new SpatialGeometryFormatterExtension().getGeometryFormatterFactories()
        );
        final MappedFieldType mapper = new GeoShapeWithDocValuesFieldMapper.Builder(
            "field",
            IndexVersion.current(),
            null,
            false,
            false,
            geoFormatterFactory
        ).setStored(true).build(MapperBuilderContext.root(false, false)).fieldType();

        Geometry geometry = WellKnownText.fromWKT(StandardValidator.instance(false), false, wktValue);

        BytesRef wkb = new BytesRef(WellKnownBinary.toWKB(geometry, randomBoolean() ? ByteOrder.BIG_ENDIAN : ByteOrder.LITTLE_ENDIAN));

        assertEquals(List.of(jsonValue), fetchStoredValue(mapper, List.of(wkb), null));
        assertEquals(List.of(wktValue), fetchStoredValue(mapper, List.of(wkb), "wkt"));
    }

    private void assertFetchSourceMVT(Object sourceValue, String mvtEquivalentAsWKT) throws IOException {
        final MappedFieldType mapper = sourceVectorTileFieldType();

        final int extent = randomIntBetween(256, 4096);
        List<?> mvtExpected = fetchSourceValue(mapper, mvtEquivalentAsWKT, "mvt(0/0/0@" + extent + ")");
        List<?> mvt = fetchSourceValue(mapper, sourceValue, "mvt(0/0/0@" + extent + ")");
        assertThat(mvt.size(), equalTo(1));
        assertThat(mvt.size(), equalTo(mvtExpected.size()));
        assertThat(mvtExpected.get(0), instanceOf(byte[].class));
        assertThat(mvt.get(0), instanceOf(byte[].class));
        assertThat((byte[]) mvt.get(0), equalTo((byte[]) mvtExpected.get(0)));
    }

    public void testFetchVectorTileFromDocValues() throws IOException {
        fetchVectorTileFromDocValues(randomMercatorPoint(), true);
        fetchVectorTileFromDocValues(new MultiPoint(randomList(1, 10, GeoShapeWithDocValuesFieldTypeTests::randomMercatorPoint)), true);
        fetchVectorTileFromDocValues(GeometryTestUtils.randomRectangle(), false);
        fetchVectorTileFromDocValues(GeometryTestUtils.randomLine(false), false);
        fetchVectorTileFromDocValues(GeometryTestUtils.randomMultiLine(false), false);
        fetchVectorTileFromDocValues(GeometryTestUtils.randomPolygon(false), false);
        fetchVectorTileFromDocValues(GeometryTestUtils.randomMultiPolygon(false), false);
    }

    private void fetchVectorTileFromDocValues(Geometry geometry, boolean expectFeatures) throws IOException {
        // Render the tile holding a vertex, so the geometry contributes to it
        final Point vertex = anyVertex(geometry);
        final int z = randomIntBetween(1, 10);
        final int x = GeoTileUtils.getXTile(vertex.getX(), 1 << z);
        final int y = GeoTileUtils.getYTile(vertex.getY(), 1 << z);
        final int extent = randomIntBetween(1 << 8, 1 << 14);
        final String format = "mvt(" + z + "/" + x + "/" + y + "@" + extent + ")";
        final FeatureFactory featureFactory = new FeatureFactory(z, x, y, extent, SimpleVectorTileFormatter.DEFAULT_BUFFER_PIXELS);

        final BytesRef docValue = encodeDocValue(geometry);
        final GeometryDocValueReader reader = new GeometryDocValueReader(GeometryDocValueFormat.V2);
        reader.reset(docValue);
        List<byte[]> expected;
        try {
            expected = featureFactory.getFeatures(reader.getGeometry(CoordinateEncoder.GEO));
        } catch (IllegalArgumentException iae) {
            expected = List.of();
        }
        if (expectFeatures) {
            assertThat(expected.isEmpty(), equalTo(false));
        }
        final List<?> features = fetchDocValues(docValuesVectorTileFieldType(), docValue, format);
        assertThat(features.size(), equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat(features.get(i), equalTo(expected.get(i)));
        }
    }

    private static Point randomMercatorPoint() {
        return new Point(GeometryTestUtils.randomLon(), randomDoubleBetween(-85, 85, true));
    }

    private static Point anyVertex(Geometry geometry) {
        return switch (geometry) {
            case Point point -> point;
            case MultiPoint multiPoint -> multiPoint.get(0);
            case Line line -> new Point(line.getX(0), line.getY(0));
            case MultiLine multiLine -> anyVertex(multiLine.get(0));
            case Polygon polygon -> anyVertex(polygon.getPolygon());
            case MultiPolygon multiPolygon -> anyVertex(multiPolygon.get(0));
            case Rectangle rectangle -> new Point(rectangle.getMinX(), rectangle.getMaxY());
            default -> throw new IllegalArgumentException("Unexpected geometry " + geometry);
        };
    }

    public void testFetchVectorTileFromSourceWhenDocValuesAreTooCoarse() {
        final MappedFieldType fieldType = docValuesVectorTileFieldType();
        final SearchExecutionContext context = searchExecutionContext(NestedLookup.EMPTY);
        // At extent 4096 a longitude step spans more than a pixel from zoom 21
        assertFetchesFromDocValues(fieldType, context, "mvt(20/0/524288@4096)", true);
        assertFetchesFromDocValues(fieldType, context, "mvt(21/0/1048576@4096)", false);
        assertFetchesFromDocValues(fieldType, context, "mvt(20/0/524288@8192)", false);
        // Close to the poles Mercator stretches a latitude step over more than a pixel from zoom 18
        assertFetchesFromDocValues(fieldType, context, "mvt(17/0/0@4096)", true);
        assertFetchesFromDocValues(fieldType, context, "mvt(18/0/0@4096)", false);
        assertFetchesFromDocValues(fieldType, context, "mvt(20/0/0@4096)", false);
        // The buffer widens a polar tile past ±85.05° of latitude
        assertFetchesFromDocValues(fieldType, context, "mvt(17/65536/0@4096:50000000)", false);
    }

    public void testFetchVectorTileFromDocValuesWhenSourceIsDisabled() {
        final MappedFieldType fieldType = docValuesVectorTileFieldType();
        final SearchExecutionContext context = searchExecutionContext(NestedLookup.EMPTY);
        when(context.isSourceEnabled()).thenReturn(false);
        assertFetchesFromDocValues(fieldType, context, "mvt(21/0/1048576@4096)", true);
        assertFetchesFromDocValues(fieldType, context, "mvt(20/0/0@4096)", true);
    }

    private static void assertFetchesFromDocValues(
        MappedFieldType fieldType,
        SearchExecutionContext context,
        String format,
        boolean fromDocValues
    ) {
        assertThat(format, fieldType.valueFetcher(context, format).storedFieldsSpec().requiresSource(), equalTo(fromDocValues == false));
    }

    public void testFetchVectorTileFromSourceWhenNested() {
        final NestedLookup nestedLookup = mock(NestedLookup.class);
        when(nestedLookup.getNestedParent("field")).thenReturn("parent");
        final MappedFieldType fieldType = docValuesVectorTileFieldType();
        assertThat(
            fieldType.valueFetcher(searchExecutionContext(nestedLookup), "mvt(0/0/0)").storedFieldsSpec().requiresSource(),
            equalTo(true)
        );
    }

    private static SearchExecutionContext searchExecutionContext(NestedLookup nestedLookup) {
        final SearchExecutionContext context = mock(SearchExecutionContext.class);
        when(context.nestedLookup()).thenReturn(nestedLookup);
        when(context.getIndexSettings()).thenReturn(IndexSettingsModule.newIndexSettings("test", Settings.EMPTY));
        when(context.isSourceEnabled()).thenReturn(true);
        when(context.sourcePath("field")).thenReturn(Set.of("field"));
        return context;
    }

    public void testFetchVectorTileFromDocValuesDateLine() throws Exception {
        final Geometry geometry = WellKnownText.fromWKT(
            StandardValidator.instance(false),
            false,
            "POLYGON((170 -10, 190 -10, 190 10, 170 10, 170 -10))"
        );
        // Doc values hold the polygon split at the dateline with quantized coordinates: the source must match to get the same pixels
        final double west = quantizeX(170);
        final double east = quantizeX(-170);
        final double south = quantizeY(-10);
        final double north = quantizeY(10);
        final Polygon quantized = new Polygon(
            new LinearRing(new double[] { west, east, east, west, west }, new double[] { south, south, north, north, south })
        );
        final String format = "mvt(0/0/0@" + randomIntBetween(256, 4096) + ")";
        final List<?> fromSource = fetchSourceValue(sourceVectorTileFieldType(), WellKnownText.toWKT(quantized), format);
        final List<?> fromDocValues = fetchDocValues(docValuesVectorTileFieldType(), encodeDocValue(geometry), format);
        assertThat(fromDocValues.size(), equalTo(1));
        assertThat(fromDocValues.size(), equalTo(fromSource.size()));
        assertThat((byte[]) fromDocValues.get(0), equalTo((byte[]) fromSource.get(0)));
    }

    public void testFetchFromDocValuesOnlyForVectorTiles() throws IOException {
        final MappedFieldType mapper = docValuesVectorTileFieldType();
        final String wktLineString = "LINESTRING (42.0 27.1, 30.0 50.0)";
        assertEquals(List.of(wktLineString), fetchSourceValue(mapper, wktLineString, "wkt"));
    }

    private static double quantizeX(double x) {
        return CoordinateEncoder.GEO.decodeX(CoordinateEncoder.GEO.encodeX(x));
    }

    private static double quantizeY(double y) {
        return CoordinateEncoder.GEO.decodeY(CoordinateEncoder.GEO.encodeY(y));
    }

    private static BytesRef encodeDocValue(Geometry geometry) {
        final GeoShapeIndexer indexer = new GeoShapeIndexer(Orientation.CCW, "field");
        final BinaryShapeDocValuesField field = new BinaryShapeDocValuesField("field", CoordinateEncoder.GEO, GeometryDocValueFormat.V2);
        final Geometry normalized = indexer.normalize(geometry);
        field.add(indexer.getIndexableFields(normalized), geometry, normalized);
        return field.binaryValue();
    }

    private List<?> fetchDocValues(MappedFieldType fieldType, BytesRef docValue, String format) throws IOException {
        try (Directory directory = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), directory)) {
            iw.addDocument(List.of(new BinaryDocValuesField(fieldType.name(), docValue)));
            try (DirectoryReader reader = iw.getReader()) {
                final ValueFetcher fetcher = fieldType.valueFetcher(searchExecutionContext(NestedLookup.EMPTY), format);
                assertThat(fetcher.storedFieldsSpec(), equalTo(StoredFieldsSpec.NO_REQUIREMENTS));
                fetcher.setNextReader(reader.leaves().get(0));
                return fetcher.fetchValues(null, 0, new ArrayList<>());
            }
        }
    }

    /** A field type that reads vector tiles from doc values, as its doc-values format can reconstruct the geometry. */
    private static MappedFieldType docValuesVectorTileFieldType() {
        return vectorTileFieldType(IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.GEOMETRY_DOC_VALUES_V2));
    }

    /** A field type that reads vector tiles from source, as its doc-values format cannot reconstruct the geometry. */
    private static MappedFieldType sourceVectorTileFieldType() {
        return vectorTileFieldType(IndexVersionUtils.randomPreviousCompatibleWriteVersion(IndexVersions.GEOMETRY_DOC_VALUES_V2));
    }

    private static MappedFieldType vectorTileFieldType(IndexVersion version) {
        final GeoFormatterFactory<Geometry> geoFormatterFactory = new GeoFormatterFactory<>(
            new SpatialGeometryFormatterExtension().getGeometryFormatterFactories()
        );
        return new GeoShapeWithDocValuesFieldMapper.Builder("field", version, null, false, false, geoFormatterFactory).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
    }
}
