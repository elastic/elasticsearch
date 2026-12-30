/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.spatial.index.mapper;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.geo.GeoJson;
import org.elasticsearch.common.geo.Orientation;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.geo.SpatialStrategy;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geometry.Circle;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.GeometryCollection;
import org.elasticsearch.geometry.Line;
import org.elasticsearch.geometry.LinearRing;
import org.elasticsearch.geometry.MultiPoint;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.utils.StandardValidator;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.AbstractGeometryFieldMapper;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.GeoShapeIndexer;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.OnScriptError;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.query.GeoShapeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.legacygeo.mapper.LegacyGeoShapeFieldMapper;
import org.elasticsearch.legacygeo.mapper.LegacyGeoShapeFieldMapper.GeoShapeFieldType;
import org.elasticsearch.lucene.spatial.BinaryShapeDocValuesField;
import org.elasticsearch.lucene.spatial.CentroidCalculator;
import org.elasticsearch.lucene.spatial.CoordinateEncoder;
import org.elasticsearch.lucene.spatial.Extent;
import org.elasticsearch.lucene.spatial.GeometryDocValueFormat;
import org.elasticsearch.lucene.spatial.GeometryDocValueReader;
import org.elasticsearch.lucene.spatial.GeometryDocValueWriter;
import org.elasticsearch.script.GeometryFieldScript;
import org.elasticsearch.script.ScriptFactory;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xpack.spatial.index.mapper.GeometricShapeSyntheticSourceSupport.FieldType;

import java.io.IOException;
import java.text.ParseException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.legacygeo.mapper.LegacyGeoShapeFieldMapper.DEPRECATED_PARAMETERS;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GeoShapeWithDocValuesFieldMapperTests extends GeoFieldMapperTests {

    @Override
    protected String getFieldName() {
        return "geo_shape";
    }

    @Override
    protected Object getSampleObjectForDocument() {
        // geo_shape parses GeoJSON objects, so the sample object must be a valid GeoJSON geometry.
        return Map.of("type", "Point", "coordinates", List.of(14.0, 15.0));
    }

    @Override
    protected boolean supportsSearchLookup() {
        return false;
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerUpdateCheck("orientation", b -> b.field("orientation", "right"), m -> {
            AbstractShapeGeometryFieldMapper<?> gsfm = (AbstractShapeGeometryFieldMapper<?>) m;
            assertEquals(Orientation.RIGHT, gsfm.orientation());
        });
        checker.registerUpdateCheck("ignore_z_value", b -> b.field("ignore_z_value", false), m -> {
            AbstractShapeGeometryFieldMapper<?> gpfm = (AbstractShapeGeometryFieldMapper<?>) m;
            assertFalse(gpfm.ignoreZValue());
        });
        checker.registerUpdateCheck("coerce", b -> b.field("coerce", true), m -> {
            AbstractShapeGeometryFieldMapper<?> gpfm = (AbstractShapeGeometryFieldMapper<?>) m;
            assertTrue(gpfm.coerce());
        });
        registerScriptChecks(checker);
    }

    protected AbstractShapeGeometryFieldType<?> fieldType(Mapper fieldMapper) {
        AbstractShapeGeometryFieldMapper<?> shapeFieldMapper = (AbstractShapeGeometryFieldMapper<?>) fieldMapper;
        return (AbstractShapeGeometryFieldType<?>) shapeFieldMapper.fieldType();
    }

    protected Class<? extends AbstractShapeGeometryFieldMapper<?>> fieldMapperClass() {
        return GeoShapeWithDocValuesFieldMapper.class;
    }

    public void testDefaultConfiguration() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        Mapper fieldMapper = mapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        AbstractShapeGeometryFieldType<?> fieldType = fieldType(fieldMapper);
        assertThat(fieldType.orientation(), equalTo(Orientation.RIGHT));
        assertTrue(fieldType.hasDocValues());
    }

    public void testDefaultDocValueConfigurationOnPre7_8() throws IOException {
        IndexVersion oldVersion = IndexVersionUtils.randomVersionBetween(IndexVersions.V_7_0_0, IndexVersions.V_7_7_0);
        DocumentMapper defaultMapper = createDocumentMapper(oldVersion, fieldMapping(this::minimalMapping));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        GeoShapeWithDocValuesFieldMapper geoShapeFieldMapper = (GeoShapeWithDocValuesFieldMapper) fieldMapper;
        assertFalse(geoShapeFieldMapper.fieldType().hasDocValues());
    }

    /**
     * Test that orientation parameter correctly parses
     */
    public void testOrientationParsing() throws IOException {

        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("orientation", "left");
        }));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        AbstractShapeGeometryFieldType<?> fieldType = fieldType(fieldMapper);
        Orientation orientation = fieldType.orientation();
        assertThat(orientation, equalTo(Orientation.CLOCKWISE));
        assertThat(orientation, equalTo(Orientation.LEFT));
        assertThat(orientation, equalTo(Orientation.CW));

        // explicit right orientation test
        defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("orientation", "right");
        }));
        fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        fieldType = fieldType(fieldMapper);
        orientation = fieldType.orientation();
        assertThat(orientation, equalTo(Orientation.COUNTER_CLOCKWISE));
        assertThat(orientation, equalTo(Orientation.RIGHT));
        assertThat(orientation, equalTo(Orientation.CCW));
    }

    /**
     * Test that coerce parameter correctly parses
     */
    public void testCoerceParsing() throws IOException {

        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("coerce", true);
        }));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        boolean coerce = ((AbstractShapeGeometryFieldMapper<?>) fieldMapper).coerce();
        assertThat(coerce, equalTo(true));

        defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("coerce", false);
        }));
        fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        coerce = ((AbstractShapeGeometryFieldMapper<?>) fieldMapper).coerce();
        assertThat(coerce, equalTo(false));

    }

    /**
     * Test that accept_z_value parameter correctly parses
     */
    public void testIgnoreZValue() throws IOException {
        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("ignore_z_value", true);
        }));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        boolean ignoreZValue = ((AbstractGeometryFieldMapper<?>) fieldMapper).ignoreZValue();
        assertThat(ignoreZValue, equalTo(true));

        // explicit false accept_z_value test
        defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("ignore_z_value", false);
        }));
        fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        ignoreZValue = ((AbstractGeometryFieldMapper<?>) fieldMapper).ignoreZValue();
        assertThat(ignoreZValue, equalTo(false));
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return true;
    }

    @Override
    protected boolean supportsColumnarIgnoreMalformed() {
        // GeoShapeParser calls MalformedValueHandler#notify(Exception) without an XContentBuilder, so
        // AbstractGeometryFieldMapper#onMalformedValue only records the field name in _ignored and nothing reaches
        // the ._on_failure column. Capturing the raw value requires CopyingXContentParser plumbing analogous to
        // GeoPointFieldMapper, which is out of scope for this PR.
        return false;
    }

    @Override
    protected List<ExampleMalformedValue> exampleMalformedValues() {
        return List.of(
            exampleMalformedValue("Bad shape").errorMatches("Unknown geometry type: bad"),
            exampleMalformedValue(
                "POLYGON ((18.9401790919516 -33.9681188869036, 18.9401790919516 -33.9681188869036, 18.9401790919517 "
                    + "-33.9681188869036, 18.9401790919517 -33.9681188869036, 18.9401790919516 -33.9681188869036))"
            ).errorMatches("at least three non-collinear points required")
        );
    }

    /**
     * Test that doc_values parameter correctly parses
     */
    public void testDocValues() throws IOException {

        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("doc_values", true);
        }));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        boolean hasDocValues = ((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().hasDocValues();
        assertTrue(hasDocValues);
        assertTrue(((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().isAggregatable());

        // explicit false doc_values
        defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("doc_values", false);
        }));
        fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        hasDocValues = ((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().hasDocValues();
        assertFalse(hasDocValues);
        assertFalse(((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().isAggregatable());
    }

    /**
     * Indices created before {@link IndexVersions#GEOMETRY_DOC_VALUES_V2} keep writing the legacy doc-values format,
     * so that their on-disk format matches what the index version declares.
     */
    public void testDocValuesFormatFollowsIndexVersion() throws IOException {
        assertDocValuesFormat(
            IndexVersionUtils.randomPreviousCompatibleWriteVersion(IndexVersions.GEOMETRY_DOC_VALUES_V2),
            GeometryDocValueFormat.LEGACY
        );
        assertDocValuesFormat(IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.GEOMETRY_DOC_VALUES_V2), GeometryDocValueFormat.V2);
    }

    private void assertDocValuesFormat(IndexVersion version, GeometryDocValueFormat expectedFormat) throws IOException {
        DocumentMapper mapper = createDocumentMapper(version, fieldMapping(b -> b.field("type", getFieldName())));
        var fieldType = (AbstractShapeGeometryFieldMapper.AbstractShapeGeometryFieldType<?>) mapper.mappers().getFieldType(FIELD_NAME);
        assertThat("index version " + version, fieldType.docValueFormat(), equalTo(expectedFormat));

        Polygon polygon = new Polygon(new LinearRing(new double[] { 0, 10, 10, 0, 0 }, new double[] { 0, 0, 10, 10, 0 }));
        ParsedDocument doc = mapper.parse(source(b -> b.field(FIELD_NAME, "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))")));
        List<IndexableField> fields = doc.rootDoc().getFields(FIELD_NAME);
        List<IndexableField> docValues = fields.stream().filter(f -> f instanceof BinaryShapeDocValuesField).toList();
        List<IndexableField> triangles = fields.stream().filter(f -> f instanceof BinaryShapeDocValuesField == false).toList();
        assertThat(docValues, hasSize(1));
        CentroidCalculator centroid = new CentroidCalculator();
        centroid.add(polygon);
        BytesRef expected = switch (expectedFormat) {
            case LEGACY -> GeometryDocValueWriter.writeLegacy(triangles, CoordinateEncoder.GEO, centroid);
            case V2 -> GeometryDocValueWriter.write(triangles, CoordinateEncoder.GEO, centroid, List.of(polygon));
        };
        assertThat("index version " + version, docValues.getFirst().binaryValue(), equalTo(expected));
    }

    /**
     * Doc values store the geometry as normalized with the orientation of the mapping, which is what fetching from source
     * returns. Geometries crossing the dateline are stored split at it, whether their longitudes are out of range or not,
     * so the reconstructed geometry is what was indexed, whatever its winding. Polygons shifted by more than one turn are
     * indexed as the band their normalization gives, which normalizing again would turn into a strip across the dateline,
     * so the band itself must be stored.
     */
    public void testDocValuesStoreNormalizedGeometry() throws IOException, ParseException {
        for (Orientation orientation : Orientation.values()) {
            DocumentMapper mapper = createDocumentMapper(
                IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.GEOMETRY_DOC_VALUES_V2),
                fieldMapping(b -> b.field("type", getFieldName()).field("orientation", orientation))
            );
            GeoShapeIndexer indexer = new GeoShapeIndexer(orientation, FIELD_NAME);
            for (String wkt : List.of(
                "POLYGON ((170 0, 190 0, 190 10, 170 10, 170 0))",
                "POLYGON ((170 0, 170 10, 190 10, 190 0, 170 0))",
                "POLYGON ((170 0, -170 0, -170 10, 170 10, 170 0))",
                "POLYGON ((-170 0, 170 0, 170 10, -170 10, -170 0))",
                "POLYGON ((170 -10, 200 -10, 200 10, 170 10, 170 -10), (175 -5, 185 -5, 185 5, 175 5, 175 -5))",
                "MULTIPOLYGON (((170 0, 170 10, 190 10, 190 0, 170 0)), ((0 0, 1 0, 1 1, 0 1, 0 0)))",
                "LINESTRING (170 0, 190 0)",
                "GEOMETRYCOLLECTION (POLYGON ((170 0, 170 10, 190 10, 190 0, 170 0)), POINT (0 0))",
                "GEOMETRYCOLLECTION (POINT (181 0))",
                "POLYGON ((530 0, 530 10, 550 10, 550 0, 530 0))",
                "POLYGON ((-530 0, -530 10, -550 10, -550 0, -530 0))",
                "POLYGON ((370 0, 370 10, 380 10, 380 0, 370 0))",
                "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"
            )) {
                String message = wkt + " with orientation " + orientation;
                ParsedDocument doc = mapper.parse(source(b -> b.field(FIELD_NAME, wkt)));
                List<IndexableField> fields = doc.rootDoc().getFields(FIELD_NAME);
                List<IndexableField> docValues = fields.stream().filter(f -> f instanceof BinaryShapeDocValuesField).toList();
                assertThat(docValues, hasSize(1));
                Geometry reconstructed = reconstruct(docValues.getFirst().binaryValue());

                Geometry normalized = indexer.normalize(WellKnownText.fromWKT(StandardValidator.instance(true), false, wkt));
                CentroidCalculator centroid = new CentroidCalculator();
                centroid.add(normalized);
                BytesRef expected = GeometryDocValueWriter.write(
                    indexer.getIndexableFields(normalized),
                    CoordinateEncoder.GEO,
                    centroid,
                    List.of(normalized)
                );
                assertThat(message, reconstructed, equalTo(reconstruct(expected)));
                assertSameCoordinates(message, normalized, reconstructed);
            }
        }
    }

    /**
     * An empty point must not add a point at (0, 0) to the indexed triangles or to the doc-value extent, whether it is
     * the whole value or part of a collection, and whether or not the collection needs normalizing.
     */
    public void testEmptyPointIsNotIndexed() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", getFieldName())));
        ParsedDocument doc = mapper.parse(source(b -> b.field(FIELD_NAME, "POINT EMPTY")));
        assertThat(doc.rootDoc().getFields(FIELD_NAME), hasSize(0));

        for (String line : List.of("LINESTRING (10 10, 20 20)", "LINESTRING (170 10, 190 20)")) {
            String collection = "GEOMETRYCOLLECTION (POINT EMPTY, " + line + ")";
            List<IndexableField> lineFields = mapper.parse(source(b -> b.field(FIELD_NAME, line))).rootDoc().getFields(FIELD_NAME);
            List<IndexableField> fields = mapper.parse(source(b -> b.field(FIELD_NAME, collection))).rootDoc().getFields(FIELD_NAME);
            assertThat(collection, fields, hasSize(lineFields.size()));
            assertThat(collection, docValueExtent(fields), equalTo(docValueExtent(lineFields)));
        }
    }

    /**
     * An empty geometry of any type is a null value: it indexes nothing, and without doc values it is not recorded in
     * {@code _field_names} either.
     */
    public void testEmptyGeometryValuesAreNotIndexed() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", getFieldName())));
        DocumentMapper noDocValuesMapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", getFieldName()).field("doc_values", false))
        );
        for (String wkt : List.of(
            "POINT EMPTY",
            "LINESTRING EMPTY",
            "POLYGON EMPTY",
            "BBOX EMPTY",
            "MULTIPOINT EMPTY",
            "MULTILINESTRING EMPTY",
            "MULTIPOLYGON EMPTY",
            "GEOMETRYCOLLECTION EMPTY"
        )) {
            assertThat(wkt, mapper.parse(source(b -> b.field(FIELD_NAME, wkt))).rootDoc().getFields(FIELD_NAME), hasSize(0));
            assertNoFieldNamesField(noDocValuesMapper.parse(source(b -> b.field(FIELD_NAME, wkt))).rootDoc());
        }
    }

    /**
     * The doc-value centroid of a collection must ignore an empty point, as the indexed triangles do. Otherwise a
     * collection of an empty point and one real point has the extent of that point but a centroid halfway to (0, 0).
     */
    public void testEmptyPointIsNotInCentroid() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", getFieldName())));
        List<IndexableField> pointFields = mapper.parse(source(b -> b.field(FIELD_NAME, "POINT (10 10)"))).rootDoc().getFields(FIELD_NAME);
        List<IndexableField> fields = mapper.parse(source(b -> b.field(FIELD_NAME, "GEOMETRYCOLLECTION (POINT EMPTY, POINT (10 10))")))
            .rootDoc()
            .getFields(FIELD_NAME);
        GeometryDocValueReader pointReader = docValueReader(pointFields);
        GeometryDocValueReader reader = docValueReader(fields);
        assertThat(reader.getExtent(), equalTo(pointReader.getExtent()));
        assertThat(reader.getCentroidX(), equalTo(pointReader.getCentroidX()));
        assertThat(reader.getCentroidY(), equalTo(pointReader.getCentroidY()));
    }

    /**
     * Doc values keep an empty value of a multi-valued field, of any type, for reconstruction, so loading from doc values gives the same
     * values as loading from source.
     */
    public void testEmptyGeometriesAreReconstructed() throws IOException, ParseException {
        DocumentMapper mapper = createDocumentMapper(
            IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.GEOMETRY_DOC_VALUES_V2),
            fieldMapping(b -> b.field("type", getFieldName()))
        );
        for (String emptyWkt : List.of(
            "POINT EMPTY",
            "LINESTRING EMPTY",
            "POLYGON EMPTY",
            "BBOX EMPTY",
            "MULTIPOINT EMPTY",
            "MULTILINESTRING EMPTY",
            "MULTIPOLYGON EMPTY",
            "GEOMETRYCOLLECTION EMPTY"
        )) {
            Geometry empty = WellKnownText.fromWKT(StandardValidator.instance(true), false, emptyWkt);
            for (List<String> values : List.of(
                List.of(emptyWkt, "LINESTRING (10 10, 20 20)"),
                List.of("LINESTRING (10 10, 20 20)", emptyWkt),
                List.of(emptyWkt, "LINESTRING (170 10, 190 20)")
            )) {
                List<IndexableField> fields = mapper.parse(source(b -> b.array(FIELD_NAME, values.toArray(String[]::new))))
                    .rootDoc()
                    .getFields(FIELD_NAME);
                List<Geometry> geometries = docValueReader(fields).getGeometries(CoordinateEncoder.GEO);
                assertThat(values.toString(), geometries, hasSize(2));
                int emptyIndex = values.indexOf(emptyWkt);
                assertThat(values.toString(), geometries.get(emptyIndex).type(), equalTo(empty.type()));
                assertThat(values.toString(), geometries.get(emptyIndex).isEmpty(), equalTo(true));
                assertThat(values.toString(), geometries.get(1 - emptyIndex).isEmpty(), equalTo(false));
            }
        }
    }

    /**
     * Without doc values, existence is recorded in {@code _field_names}, which a value with nothing to index must not add to.
     */
    public void testEmptyPointWithoutDocValuesIsNotInFieldNames() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", getFieldName()).field("doc_values", false)));
        assertNoFieldNamesField(mapper.parse(source(b -> b.field(FIELD_NAME, "POINT EMPTY"))).rootDoc());
        assertNotNull(mapper.parse(source(b -> b.field(FIELD_NAME, "POINT (10 10)"))).rootDoc().getField(FieldNamesFieldMapper.NAME));
    }

    private Extent docValueExtent(List<IndexableField> fields) throws IOException {
        return docValueReader(fields).getExtent();
    }

    private static GeometryDocValueReader docValueReader(List<IndexableField> fields) throws IOException {
        List<IndexableField> docValues = fields.stream().filter(f -> f instanceof BinaryShapeDocValuesField).toList();
        assertThat(docValues, hasSize(1));
        GeometryDocValueReader reader = new GeometryDocValueReader(GeometryDocValueFormat.V2);
        reader.reset(docValues.getFirst().binaryValue());
        return reader;
    }

    /** Asserts that two geometries have the same structure, and the same coordinates up to quantization. */
    private static void assertSameCoordinates(String message, Geometry expected, Geometry actual) {
        assertThat(message, actual.type(), equalTo(expected.type()));
        switch (expected) {
            case GeometryCollection<?> expectedCollection -> {
                GeometryCollection<?> actualCollection = (GeometryCollection<?>) actual;
                assertThat(message, actualCollection.size(), equalTo(expectedCollection.size()));
                for (int i = 0; i < expectedCollection.size(); i++) {
                    assertSameCoordinates(message, expectedCollection.get(i), actualCollection.get(i));
                }
            }
            case Polygon expectedPolygon -> {
                Polygon actualPolygon = (Polygon) actual;
                assertThat(message, actualPolygon.getNumberOfHoles(), equalTo(expectedPolygon.getNumberOfHoles()));
                assertSameCoordinates(message, expectedPolygon.getPolygon(), actualPolygon.getPolygon());
                for (int i = 0; i < expectedPolygon.getNumberOfHoles(); i++) {
                    assertSameCoordinates(message, expectedPolygon.getHole(i), actualPolygon.getHole(i));
                }
            }
            case Line expectedLine -> {
                Line actualLine = (Line) actual;
                assertThat(message, actualLine.length(), equalTo(expectedLine.length()));
                for (int i = 0; i < expectedLine.length(); i++) {
                    assertThat(message, actualLine.getX(i), closeTo(expectedLine.getX(i), 1e-6));
                    assertThat(message, actualLine.getY(i), closeTo(expectedLine.getY(i), 1e-6));
                }
            }
            case Point expectedPoint -> {
                assertThat(message, ((Point) actual).getX(), closeTo(expectedPoint.getX(), 1e-6));
                assertThat(message, ((Point) actual).getY(), closeTo(expectedPoint.getY(), 1e-6));
            }
            default -> throw new AssertionError("unexpected geometry " + expected.type());
        }
    }

    private static Geometry reconstruct(BytesRef docValue) throws IOException {
        GeometryDocValueReader reader = new GeometryDocValueReader(GeometryDocValueFormat.V2);
        reader.reset(docValue);
        return reader.getGeometry(CoordinateEncoder.GEO);
    }

    /**
     * Test that store parameter correctly parses
     */
    public void testStore() throws IOException {
        DocumentMapper defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("store", true);
        }));
        Mapper fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        boolean isStored = ((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().isStored();
        assertTrue(isStored);

        // explicit false doc_values
        defaultMapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("store", false);
        }));
        fieldMapper = defaultMapper.mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        isStored = ((AbstractGeometryFieldMapper<?>) fieldMapper).fieldType().isStored();
        assertFalse(isStored);
    }

    public void testShapeMapperMerge() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("orientation", "ccw");
        }));

        merge(mapperService, fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("orientation", "cw");
        }));

        Mapper fieldMapper = mapperService.documentMapper().mappers().getMapper(FIELD_NAME);
        assertThat(fieldMapper, instanceOf(fieldMapperClass()));

        AbstractShapeGeometryFieldType<?> fieldType = fieldType(fieldMapper);
        assertThat(fieldType.orientation(), equalTo(Orientation.CW));
    }

    public void testInvalidCurrentVersion() {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> super.createMapperService(IndexVersion.current(), fieldMapping((b) -> {
                b.field("type", getFieldName()).field("strategy", "recursive");
            }))
        );
        assertThat(
            e.getMessage(),
            containsString("using deprecated parameters [strategy] " + "in mapper [field] of type [geo_shape] is no longer allowed")
        );
    }

    /**
     * Test that we can parse legacy v7 "geo_shape" parameters for BWC with read-only N-2 indices
     */
    public void testGeoShapeLegacyParametersParsing() throws Exception {
        // deprecated parameters needed for bwc with read-only version 7 indices
        assertEquals(Set.of("strategy", "tree", "tree_levels", "precision", "distance_error_pct", "points_only"), DEPRECATED_PARAMETERS);

        for (String deprecatedParam : DEPRECATED_PARAMETERS) {
            Object value = switch (deprecatedParam) {
                case "tree" -> randomFrom("quadtree", "geohash");
                case "tree_levels" -> 6;
                case "distance_error_pct" -> "0.01";
                case "points_only" -> true;
                case "strategy" -> "recursive";
                case "precision" -> "50m";
                default -> throw new IllegalStateException("Unexpected value: " + deprecatedParam);
            };

            // indices created before 8 should allow parameters but issue a warning
            IndexVersion pre8version = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.V_8_0_0);
            MapperService m = createMapperService(
                pre8version,
                fieldMapping(b -> b.field("type", getFieldName()).field(deprecatedParam, value))
            );

            // check mapper
            Mapper mapper = m.mappingLookup().getMapper("field");
            assertThat(mapper, instanceOf(LegacyGeoShapeFieldMapper.class));

            // check document parsing
            MultiPoint multiPoint = GeometryTestUtils.randomMultiPoint(false);
            assertNotNull(m.documentMapper().parse(source(b -> {
                b.field("field");
                GeoJson.toXContent(multiPoint, b, null);
            })));

            // check for correct field type and that a query can be created
            MappedFieldType fieldType = m.fieldType("field");
            assertThat(fieldType, instanceOf(GeoShapeFieldType.class));
            GeoShapeFieldType ft = (GeoShapeFieldType) fieldType;

            SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
            when(searchExecutionContext.allowExpensiveQueries()).thenReturn(true);
            assertNotNull(
                ft.geoShapeQuery(searchExecutionContext, "location", SpatialStrategy.TERM, ShapeRelation.INTERSECTS, new Point(-10, 10))
            );
            if (deprecatedParam.equals("strategy") == false) {
                assertFieldWarnings(deprecatedParam, "strategy");
            } else {
                assertFieldWarnings(deprecatedParam);
            }

            // indices created after 8 should throw an error
            IndexVersion post8version = IndexVersionUtils.randomCompatibleWriteVersion();
            Exception ex = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(post8version, fieldMapping(b -> b.field("type", getFieldName()).field(deprecatedParam, value)))
            );
            assertThat(
                ex.getMessage(),
                containsString(
                    "Failed to parse mapping: using deprecated parameters ["
                        + deprecatedParam
                        + "] in mapper [field] of type [geo_shape] is no longer allowed"
                )
            );
        }
    }

    public void testGeoShapeLegacyMerge() throws Exception {
        IndexVersion version = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.V_8_0_0);
        MapperService m = createMapperService(version, fieldMapping(b -> b.field("type", getFieldName())));
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(m, fieldMapping(b -> b.field("type", getFieldName()).field("strategy", "recursive")))
        );

        assertThat(e.getMessage(), containsString("mapper [field] of type [geo_shape] cannot change strategy from [BKD] to [recursive]"));
        assertFieldWarnings("strategy");

        MapperService lm = createMapperService(version, fieldMapping(b -> b.field("type", getFieldName()).field("strategy", "recursive")));
        e = expectThrows(IllegalArgumentException.class, () -> merge(lm, fieldMapping(b -> b.field("type", getFieldName()))));
        assertThat(e.getMessage(), containsString("mapper [field] of type [geo_shape] cannot change strategy from [recursive] to [BKD]"));
        assertFieldWarnings("strategy");
    }

    public void testGeoShapeLegacyCircle() throws Exception {
        IndexVersion version = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.V_8_0_0);
        MapperService mapperService = createMapperService(version, fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("strategy", "recursive");
            b.field("tree", "geohash");
        }));
        assertWarnings(
            "Parameter [strategy] is deprecated and will be removed in a future version",
            "Parameter [tree] is deprecated and will be removed in a future version"
        );

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = new RandomIndexWriter(random(), directory);
            Circle circle = new Circle(30, 50, 77000);

            LuceneDocument doc = mapperService.documentMapper().parse(source(b -> {
                b.field("field");
                GeoJson.toXContent(circle, b, null);
            })).rootDoc();
            iw.addDocument(doc);
            iw.close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = createSearchExecutionContext(mapperService, newSearcher(reader));
                GeoShapeQueryBuilder queryBuilder = new GeoShapeQueryBuilder("field", new Circle(30, 50, 77000));
                TopDocs docs = context.searcher().search(queryBuilder.toQuery(context), 1);
                assertThat(docs.totalHits.value(), equalTo(1L));
                assertThat(docs.totalHits.relation(), equalTo(TotalHits.Relation.EQUAL_TO));
            }
        }
    }

    private void assertFieldWarnings(String... fieldNames) {
        String[] warnings = new String[fieldNames.length];
        for (int i = 0; i < fieldNames.length; ++i) {
            warnings[i] = "Parameter [" + fieldNames[i] + "] " + "is deprecated and will be removed in a future version";
        }
        assertWarnings(warnings);
    }

    public void testSerializeDefaults() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        String serialized = toXContentString(mapperService);
        assertTrue(serialized, serialized.contains("\"orientation\":\"" + Orientation.RIGHT + "\""));
        assertTrue(serialized, serialized.contains("\"doc_values\":true"));
        assertTrue(serialized, serialized.contains("\"store\":false"));
        assertTrue(serialized, serialized.contains("\"index\":true"));
    }

    public void testSerializeNonDefaultsDefaults() throws Exception {
        boolean docValues = randomBoolean();
        boolean store = randomBoolean();
        boolean index = randomBoolean();
        Orientation orientation = randomBoolean() ? Orientation.LEFT : Orientation.RIGHT;
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("doc_values", docValues);
            b.field("store", store);
            b.field("index", index);
            b.field("orientation", orientation);
        }));
        String serialized = toXContentString(mapperService);
        assertTrue(serialized, serialized.contains("\"orientation\":\"" + orientation + "\""));
        assertTrue(serialized, serialized.contains("\"doc_values\":" + docValues));
        assertTrue(serialized, serialized.contains("\"store\":" + store));
        assertTrue(serialized, serialized.contains("\"index\":" + index));
    }

    public void testSerializeDocValues() throws IOException {
        boolean docValues = randomBoolean();
        MapperService mapperService = createMapperService(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("doc_values", docValues);
        }));
        String serialized = toXContentString(mapperService);
        assertTrue(serialized, serialized.contains("\"orientation\":\"" + Orientation.RIGHT + "\""));
        assertTrue(serialized, serialized.contains("\"doc_values\":" + docValues));
        assertTrue(serialized, serialized.contains("\"store\":false"));
        assertTrue(serialized, serialized.contains("\"index\":true"));
    }

    public void testShapeArrayParsing() throws Exception {

        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> {
            b.field("type", getFieldName());
            b.field("store", true);
        }));

        SourceToParse sourceToParse = source(b -> {
            b.startArray(FIELD_NAME)
                .startObject()
                .field("type", "Point")
                .startArray("coordinates")
                .value(176.0)
                .value(15.0)
                .endArray()
                .endObject()
                .startObject()
                .field("type", "Point")
                .startArray("coordinates")
                .value(76.0)
                .value(-15.0)
                .endArray()
                .endObject()
                .endArray();
        });

        ParsedDocument document = mapper.parse(sourceToParse);
        assertThat(document.docs(), hasSize(1));
        List<IndexableField> fields = document.docs().get(0).getFields(FIELD_NAME);
        // 2 BKD points, 2 stored fields and 1 doc value
        assertThat(fields, hasSize(5));
    }

    public void testMultiFieldsDeprecationWarning() throws Exception {
        createDocumentMapper(fieldMapping(b -> {
            minimalMapping(b);
            b.startObject("fields");
            b.startObject("keyword").field("type", "keyword").endObject();
            b.endObject();
        }));
        assertWarnings("Adding multifields to [" + getFieldName() + "] mappers has no effect");
    }

    public void testSelfIntersectPolygon() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        DocumentParsingException ex = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("field", "POLYGON((0 0, 1 1, 0 1, 1 0, 0 0))")))
        );
        assertThat(ex.getCause().getMessage(), containsString("Polygon self-intersection at lat=0.5 lon=0.5"));
    }

    public String toXContentString(MapperService mapperService) throws IOException {
        return fieldMappingToString(mapperService, FIELD_NAME, INCLUDE_DEFAULTS);
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        assumeFalse("Test implemented in a follow up", true);
        return null;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new GeometricShapeSyntheticSourceSupport(FieldType.GEO_SHAPE, ignoreMalformed);
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        return new IngestScriptSupport() {
            protected ScriptFactory emptyFieldScript() {
                return (GeometryFieldScript.Factory) (
                    fieldName,
                    params,
                    searchLookup,
                    onScriptError) -> (GeometryFieldScript.LeafFactory) ctx -> new GeometryFieldScript(
                        fieldName,
                        params,
                        searchLookup,
                        OnScriptError.FAIL,
                        ctx
                    ) {
                        @Override
                        public void execute() {}
                    };
            }

            protected ScriptFactory nonEmptyFieldScript() {
                return emptyFieldScript();
            }
        };
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of();
    }

    @Override
    protected boolean supportsDynamicallyAddedMultiFields() {
        // multi-fields have no effect on a geo_shape field, and adding one is only warned about
        return false;
    }
}
