/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.vectors;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOConsumer;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.codec.vectors.BFloat16;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfAutoCalibrationProfile;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93HnswBinaryQuantizedVectorsFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93HnswVectorsFormat;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperFeatures;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DenseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.search.vectors.IVFKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.PostFilterKnnQuery;
import org.elasticsearch.search.vectors.RescoreKnnVectorQuery;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.simdvec.ESVectorizationProvider;
import org.elasticsearch.simdvec.VectorScorerFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.hamcrest.Matcher;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH;
import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN;
import static org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase.randomNormalizedVector;
import static org.elasticsearch.common.util.concurrent.EsExecutors.NODE_PROCESSORS_SETTING;
import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DEFAULT_OVERSAMPLE;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapperTestUtils.getFieldType;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapperTestUtils.getIndexOptions;
import static org.elasticsearch.index.mapper.vectors.DenseVectorTestSettingsBuilder.EXPERIMENTAL_FEATURES_DISABLED;
import static org.elasticsearch.index.mapper.vectors.DenseVectorTestSettingsBuilder.EXPERIMENTAL_FEATURES_ENABLED;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DenseVectorFieldMapperTests extends SyntheticVectorsMapperTestCase {

    private static final IndexVersion INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION = IndexVersions.V_8_10_0;
    private final ElementType elementType;
    private final boolean indexed;
    private final boolean indexOptionsSet;
    private final int dims;

    public DenseVectorFieldMapperTests() {
        this.elementType = randomFrom(ElementType.BYTE, ElementType.FLOAT, ElementType.BFLOAT16, ElementType.BIT);
        this.indexed = usually();
        this.indexOptionsSet = this.indexed && randomBoolean();
        int baseDims = ElementType.BIT == elementType ? 4 * Byte.SIZE : 4;
        int randomMultiplier = switch (elementType) {
            case FLOAT, BFLOAT16 -> randomIntBetween(1, 64);
            case BYTE, BIT -> 1;
        };
        this.dims = baseDims * randomMultiplier;
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        indexMapping(b, IndexVersion.current());
    }

    @Override
    protected void minimalMapping(XContentBuilder b, IndexVersion indexVersion) throws IOException {
        indexMapping(b, indexVersion);
    }

    @Override
    public void testEmbeddingsFieldAndFormat() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        MappedFieldType fieldType = mapperService.fieldType("field");
        assertEquals(new FieldAndFormat("field", null), fieldType.embeddingsFieldAndFormat(null));
        assertEquals(new FieldAndFormat("field", null), fieldType.embeddingsFieldAndFormat(VectorType.DENSE_VECTOR));
        assertUnsupportedEmbeddings(fieldType, VectorType.SPARSE_VECTOR);
        assertParseMinimalWarnings();
    }

    @Override
    public void testNotIndexed() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::notIndexedMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", getSampleValueForDocument())));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields.size(), equalTo(1));
        assertThat(fields.get(0).fieldType().vectorDimension(), equalTo(0));
        assertThat(fields.get(0).fieldType().docValuesType(), equalTo(DocValuesType.BINARY));
    }

    @Override
    public void testDisableDefaultIndex() throws IOException {
        var settings = new DenseVectorTestSettingsBuilder().indexDisabledByDefault(true).build();
        var mappingBuilder = new DenseVectorMappingBuilder().dims(dims);
        if (elementType != ElementType.FLOAT) {
            mappingBuilder.elementType(elementType);
        }

        var mapperService = createMapperService(settings, fieldMapping(mappingBuilder::build));
        var documentMapper = mapperService.documentMapper();

        ParsedDocument doc = documentMapper.parse(source(b -> b.field("field", this.getSampleValueForDocument())));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields.size(), equalTo(1));
        assertThat(fields.get(0).fieldType().vectorDimension(), equalTo(0));
        assertThat(fields.get(0).fieldType().docValuesType(), equalTo(DocValuesType.BINARY));
    }

    /**
     * A non-indexed vector is held in binary doc values, so it is left out of the stored {@code _source} rather than written
     * a second time. A document indexed before the exclusion applied still carries it there; reading that one patches the
     * same value over it rather than adding a second copy.
     */
    public void testVectorIsNotStoredInSourceWhenNotIndexed() throws IOException {
        String mapping = Strings.toString(fieldMapping(this::notIndexedMapping));
        Object sample = getSampleValueForDocument(false);

        var settings = new DenseVectorTestSettingsBuilder().excludeSourceVectors(true).build();
        MapperService mapperService = createMapperService(settings, mapping);
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", sample)));
        assertThat(storedSource(doc).utf8ToString(), equalTo("{}"));

        var legacySettings = new DenseVectorTestSettingsBuilder().excludeSourceVectors(false).build();
        MapperService legacy = createMapperService(legacySettings, mapping);
        ParsedDocument legacyDoc = legacy.documentMapper().parse(source(b -> b.field("field", sample)));
        BytesReference legacySource = storedSource(legacyDoc);
        assertThat(legacySource.utf8ToString(), not("{}"));

        withLuceneIndex(mapperService, iw -> iw.addDocument(legacyDoc.rootDoc()), reader -> {
            var provider = SourceProvider.fromLookup(
                mapperService.mappingLookup(),
                null,
                mapperService.getMapperMetrics().sourceFieldMetrics(),
                null
            );
            Source loaded = provider.getSource(reader.leaves().get(0), 0);
            assertToXContentEquivalent(legacySource, loaded.internalSourceRef(), XContentType.JSON);
        });
    }

    private static BytesReference storedSource(ParsedDocument doc) {
        return new BytesArray(doc.rootDoc().getField(SourceFieldMapper.NAME).binaryValue());
    }

    @Override
    protected List<CheckedConsumer<XContentBuilder, IOException>> vectorMappings() {
        // A non-indexed vector is held in binary doc values rather than the vector index, so it is patched back into
        // _source by a different loader. Cover both, regardless of what `indexed` was randomized to.
        return List.of(this::minimalMapping, this::notIndexedMapping);
    }

    private void notIndexedMapping(XContentBuilder b) throws IOException {
        var mapping = new DenseVectorMappingBuilder().dims(dims).index(false);
        if (elementType != ElementType.FLOAT) {
            mapping.elementType(elementType);
        }
        mapping.build(b);
    }

    private void indexMapping(XContentBuilder b, IndexVersion indexVersion) throws IOException {
        // Serialize if it's new index version, or it was not the default for previous indices
        var mapping = new DenseVectorMappingBuilder().dims(dims);
        if (indexVersion.onOrAfter(DenseVectorFieldMapper.INDEXED_BY_DEFAULT_INDEX_VERSION) || indexed) {
            mapping.index(indexed);
        }

        if ((indexVersion.onOrAfter(DenseVectorFieldMapper.DEFAULT_TO_INT8)
            || indexVersion.onOrAfter(DenseVectorFieldMapper.DEFAULT_TO_BBQ))
            && indexed
            && DenseVectorFieldMapperTestUtils.elementTypesWithDefaultIndexOptions(indexVersion).contains(elementType)
            && indexOptionsSet == false) {
            if (indexVersion.onOrAfter(DenseVectorFieldMapper.DEFAULT_TO_BBQ)
                && dims >= DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD) {
                mapping.indexOptions(
                    Map.of("type", "bbq_hnsw", "m", 16, "ef_construction", 100, "rescore_vector", Map.of("oversample", DEFAULT_OVERSAMPLE))
                );
            } else {
                mapping.indexOptions(Map.of("type", "int8_hnsw", "m", 16, "ef_construction", 100));
            }
        }

        if (indexed) {
            mapping.similarity(elementType == ElementType.BIT ? VectorSimilarity.L2_NORM : VectorSimilarity.DOT_PRODUCT);
            if (indexOptionsSet) {
                mapping.indexOptions(Map.of("type", "hnsw", "m", 5, "ef_construction", 50));
            }
        }

        if (elementType != ElementType.FLOAT) {
            mapping.elementType(elementType);
        }

        mapping.build(b);
    }

    @Override
    protected Object getSampleValueForDocument(boolean binaryFormat) {
        if (binaryFormat) {
            byte[] toEncode = switch (elementType) {
                case FLOAT -> {
                    float[] array = randomNormalizedVector(this.dims);
                    final ByteBuffer buffer = ByteBuffer.allocate(Float.BYTES * array.length);
                    buffer.asFloatBuffer().put(array);
                    yield buffer.array();
                }
                case BFLOAT16 -> {
                    float[] array = randomNormalizedVector(this.dims);
                    byte[] buffer = new byte[BFloat16.BYTES * array.length];
                    BFloat16.floatToBFloat16(array, 0, buffer, 0, dims, ByteOrder.BIG_ENDIAN);
                    yield buffer;
                }
                case BYTE -> randomByteArrayOfLength(dims);
                case BIT -> randomByteArrayOfLength(this.dims / Byte.SIZE);
            };
            return Base64.getEncoder().encodeToString(toEncode);
        } else {
            return switch (elementType) {
                case FLOAT -> convertToList(randomNormalizedVector(this.dims));
                case BFLOAT16 -> convertToBFloat16List(randomNormalizedVector(this.dims));
                case BYTE -> convertToList(randomByteArrayOfLength(dims));
                case BIT -> convertToList(randomByteArrayOfLength(this.dims / Byte.SIZE));
            };
        }
    }

    @Override
    protected Object getSampleValueForDocument() {
        return getSampleValueForDocument(randomBoolean());
    }

    public static List<Float> convertToList(float[] vector) {
        List<Float> list = new ArrayList<>(vector.length);
        for (float v : vector) {
            list.add(v);
        }
        return list;
    }

    public static List<Float> convertToBFloat16List(float[] vector) {
        List<Float> list = new ArrayList<>(vector.length);
        for (float v : vector) {
            list.add(BFloat16.truncateToBFloat16(v));
        }
        return list;
    }

    public static List<Byte> convertToList(byte[] vector) {
        List<Byte> list = new ArrayList<>(vector.length);
        for (byte v : vector) {
            list.add(v);
        }
        return list;
    }

    private static void registerConflict(
        ParameterChecker checker,
        String param,
        IOConsumer<XContentBuilder> base,
        String changeField,
        Object original,
        Object change
    ) throws IOException {
        registerConflict(checker, param, base, b -> b.field(changeField, original), b -> b.field(changeField, change));
    }

    private static void registerConflict(
        ParameterChecker checker,
        String param,
        IOConsumer<XContentBuilder> base,
        IOConsumer<XContentBuilder> original,
        IOConsumer<XContentBuilder> change
    ) throws IOException {
        checker.registerConflictCheck(param, fieldMapping(b -> {
            base.accept(b);
            original.accept(b);
        }), fieldMapping(b -> {
            base.accept(b);
            change.accept(b);
        }));
    }

    private static void registerIndexOptionsUpdate(
        ParameterChecker checker,
        IOConsumer<XContentBuilder> base,
        String changeOptionField,
        Object originalOption,
        Object changeOption,
        Matcher<String> check
    ) throws IOException {
        registerIndexOptionsUpdate(
            checker,
            base,
            b -> b.field(changeOptionField, originalOption),
            b -> b.field(changeOptionField, changeOption),
            check
        );
    }

    private static void registerIndexOptionsUpdate(
        ParameterChecker checker,
        IOConsumer<XContentBuilder> base,
        IOConsumer<XContentBuilder> originalOptions,
        IOConsumer<XContentBuilder> changeOptions,
        Matcher<String> check
    ) throws IOException {
        checker.registerUpdateCheck("index_options", b -> {
            base.accept(b);
            b.startObject("index_options");
            originalOptions.accept(b);
            b.endObject();
        }, b -> {
            base.accept(b);
            b.startObject("index_options");
            changeOptions.accept(b);
            b.endObject();
        }, (mapperService, m) -> {
            try {
                assertThat(fieldMappingToString(mapperService, "field"), check);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        var indexedMapping = new DenseVectorMappingBuilder().dims(dims).index(true);
        var bbqMapping = indexedMapping.clone().dims(dims * 16);

        registerConflict(checker, "dims", b -> new DenseVectorMappingBuilder().build(b), "dims", dims, dims + 8);
        registerConflict(checker, "similarity", indexedMapping::build, "similarity", "dot_product", "l2_norm");
        registerConflict(
            checker,
            "index",
            b -> new DenseVectorMappingBuilder().dims(dims).build(b),
            b -> b.field("index", true).field("similarity", "dot_product"),
            b -> b.field("index", false)
        );
        registerConflict(
            checker,
            "element_type",
            b -> indexedMapping.clone().similarity(VectorSimilarity.DOT_PRODUCT).build(b),
            "element_type",
            "byte",
            "float"
        );
        registerConflict(
            checker,
            "element_type",
            b -> new DenseVectorMappingBuilder().index(true).similarity(VectorSimilarity.L2_NORM).build(b),
            b -> b.field("dims", dims).field("element_type", "float"),
            b -> b.field("dims", dims * 8).field("element_type", "bit")
        );
        registerConflict(
            checker,
            "element_type",
            b -> new DenseVectorMappingBuilder().index(true).similarity(VectorSimilarity.L2_NORM).build(b),
            b -> b.field("dims", dims).field("element_type", "float"),
            b -> b.field("dims", dims * 8).field("element_type", "bit")
        );

        // update for flat
        for (String newType : List.of("int8_flat", "int4_flat", "hnsw", "int8_hnsw", "int4_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                indexedMapping::build,
                "type",
                "flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }
        for (String newType : List.of("bbq_flat", "bbq_hnsw")) {
            registerIndexOptionsUpdate(checker, bbqMapping::build, "type", "flat", newType, containsString("\"type\":\"" + newType + "\""));
        }

        // update for int8_flat
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "int8_flat")),
            b -> b.field("index_options", Map.of("type", "flat"))
        );
        for (String newType : List.of("int4_flat", "hnsw", "int8_hnsw", "int4_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                indexedMapping::build,
                "type",
                "int8_flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }
        for (String newType : List.of("bbq_flat", "bbq_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                bbqMapping::build,
                "type",
                "int8_flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }

        // update for hnsw
        for (String newType : List.of("flat", "int8_flat", "int4_flat")) {
            registerConflict(
                checker,
                "index_options",
                indexedMapping::build,
                b -> b.field("index_options", Map.of("type", "hnsw")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }
        for (String newType : List.of("int8_hnsw", "int4_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                indexedMapping::build,
                "type",
                "hnsw",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }
        registerIndexOptionsUpdate(
            checker,
            indexedMapping::build,
            b -> b.field("type", "hnsw"),
            b -> b.field("type", "hnsw").field("m", 100),
            containsString("\"m\":100")
        );
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "hnsw", "m", 32)),
            b -> b.field("index_options", Map.of("type", "hnsw", "m", 16))
        );
        registerConflict(
            checker,
            "index_options",
            bbqMapping::build,
            b -> b.field("index_options", Map.of("type", "hnsw")),
            b -> b.field("index_options", Map.of("type", "bbq_flat"))
        );
        for (String newType : List.of("bbq_hnsw")) {
            registerIndexOptionsUpdate(checker, bbqMapping::build, "type", "hnsw", newType, containsString("\"type\":\"" + newType + "\""));
        }

        // update for int8_hnsw
        registerIndexOptionsUpdate(
            checker,
            indexedMapping::build,
            b -> b.field("type", "int8_hnsw"),
            b -> b.field("type", "int8_hnsw").field("m", 256),
            containsString("\"m\":256")
        );
        registerIndexOptionsUpdate(
            checker,
            indexedMapping::build,
            b -> b.field("type", "int8_hnsw"),
            b -> b.field("type", "int4_hnsw").field("m", 256),
            containsString("\"type\":\"int4_hnsw\"")
        );
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "int8_hnsw", "m", 32)),
            b -> b.field("index_options", Map.of("type", "int8_hnsw", "m", 16))
        );
        for (String newType : List.of("flat", "int8_flat", "int4_flat")) {
            registerConflict(
                checker,
                "index_options",
                indexedMapping::build,
                b -> b.field("index_options", Map.of("type", "int8_hnsw")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }
        registerConflict(
            checker,
            "index_options",
            bbqMapping::build,
            b -> b.field("index_options", Map.of("type", "int8_hnsw")),
            b -> b.field("index_options", Map.of("type", "bbq_flat"))
        );
        for (String newType : List.of("bbq_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                bbqMapping::build,
                "type",
                "int8_hnsw",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }

        // update for int4_flat
        for (String newType : List.of("hnsw", "int8_hnsw", "int4_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                indexedMapping::build,
                "type",
                "int4_flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }
        for (String newType : List.of("flat", "int8_flat")) {
            registerConflict(
                checker,
                "index_options",
                indexedMapping::build,
                b -> b.field("index_options", Map.of("type", "int4_flat")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }
        for (String newType : List.of("bbq_flat", "bbq_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                bbqMapping::build,
                "type",
                "int4_flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }

        // update for int4_hnsw
        registerIndexOptionsUpdate(
            checker,
            indexedMapping::build,
            b -> b.field("type", "int4_hnsw"),
            b -> b.field("type", "int4_hnsw").field("m", 256),
            containsString("\"m\":256")
        );
        registerIndexOptionsUpdate(
            checker,
            indexedMapping::build,
            b -> b.field("type", "int4_hnsw").field("m", 4),
            b -> b.field("type", "int4_hnsw").field("m", 100),
            containsString("\"m\":100")
        );
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "int4_hnsw", "m", 32)),
            b -> b.field("index_options", Map.of("type", "int4_hnsw", "m", 16))
        );
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "int4_hnsw", "m", 32)),
            b -> b.field("index_options", Map.of("type", "int8_hnsw", "m", 16))
        );
        registerConflict(
            checker,
            "index_options",
            indexedMapping::build,
            b -> b.field("index_options", Map.of("type", "int4_hnsw", "m", 32)),
            b -> b.field("index_options", Map.of("type", "hnsw", "m", 16))
        );
        for (String newType : List.of("flat", "int8_flat", "int4_flat")) {
            registerConflict(
                checker,
                "index_options",
                indexedMapping::build,
                b -> b.field("index_options", Map.of("type", "int4_hnsw")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }
        registerConflict(
            checker,
            "index_options",
            bbqMapping::build,
            b -> b.field("index_options", Map.of("type", "int4_hnsw")),
            b -> b.field("index_options", Map.of("type", "bbq_flat"))
        );
        for (String newType : List.of("bbq_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                bbqMapping::build,
                "type",
                "int4_hnsw",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }

        // update for bbq_flat
        for (String newType : List.of("bbq_hnsw")) {
            registerIndexOptionsUpdate(
                checker,
                bbqMapping::build,
                "type",
                "bbq_flat",
                newType,
                containsString("\"type\":\"" + newType + "\"")
            );
        }
        for (String newType : List.of("flat", "int8_flat", "int4_flat", "hnsw", "int8_hnsw", "int4_hnsw")) {
            registerConflict(
                checker,
                "index_options",
                bbqMapping::build,
                b -> b.field("index_options", Map.of("type", "bbq_flat")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }

        // update for bbq_hnsw
        for (String newType : List.of("flat", "int8_flat", "int4_flat", "hnsw", "int8_hnsw", "int4_hnsw")) {
            registerConflict(
                checker,
                "index_options",
                bbqMapping::build,
                b -> b.field("index_options", Map.of("type", "bbq_hnsw")),
                b -> b.field("index_options", Map.of("type", newType))
            );
        }

        // update for bbq_disk
        registerIndexOptionsUpdate(
            checker,
            bbqMapping::build,
            b -> b.field("type", "bbq_disk").field("cluster_size", 1000),
            b -> b.field("type", "bbq_disk").field("cluster_size", 500),
            containsString("\"cluster_size\":500")
        );
        registerConflict(
            checker,
            "index_options",
            bbqMapping::build,
            b -> b.field("index_options", Map.of("type", "bbq_disk", "precondition", true)),
            b -> b.field("index_options", Map.of("type", "bbq_disk", "precondition", false))
        );
        registerIndexOptionsUpdate(
            checker,
            bbqMapping::build,
            b -> b.field("type", "bbq_disk").field("bits", 4),
            b -> b.field("type", "bbq_disk").field("bits", 2),
            containsString("\"bits\":2")
        );
        registerIndexOptionsUpdate(checker, bbqMapping::build, b -> {
            b.field("type", "bbq_disk").field("bits", 4);
            b.startObject("rescore_vector");
            b.field("oversample", 3f);
            b.endObject();
        }, b -> {
            b.field("type", "bbq_disk").field("bits", 4);
            b.startObject("rescore_vector");
            b.field("oversample", 4f);
            b.endObject();
        }, containsString("\"oversample\":4.0"));
    }

    @Override
    protected boolean supportsStoredFields() {
        return false;
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected void assertSearchable(MappedFieldType fieldType) {
        assertThat(fieldType, instanceOf(DenseVectorFieldType.class));
        if (indexed) {
            assertTrue(fieldType.indexType().hasVectors());
        } else {
            assertTrue(fieldType.indexType().hasOnlyDocValues());
        }
        assertEquals(fieldType.isSearchable(), indexed);
    }

    protected void assertExistsQuery(MappedFieldType fieldType, Query query, LuceneDocument fields) {
        assertThat(query, instanceOf(FieldExistsQuery.class));
        FieldExistsQuery existsQuery = (FieldExistsQuery) query;
        assertEquals("field", existsQuery.getField());
        assertNoFieldNamesField(fields);
    }

    // We override this because dense vectors are the only field type that are not aggregatable but
    // that do provide fielddata. TODO: resolve this inconsistency!
    @Override
    public void testAggregatableConsistency() {}

    public void testIVFParsing() throws IOException {
        var base = new DenseVectorMappingBuilder().dims(128).index(true).similarity(VectorSimilarity.DOT_PRODUCT);
        {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_ENABLED,
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_disk", "bits", 4)).build(b))
            );

            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(4, indexOptions.bits, 0.0F);
            assertNull(indexOptions.rescoreVector);
            assertEquals(ES940DiskBBQVectorsFormat.DEFAULT_VECTORS_PER_CLUSTER, indexOptions.clusterSize);
            assertEquals(-1, indexOptions.getFlatIndexThreshold());
            assertEquals(0.0, indexOptions.defaultVisitPercentage, 0.0);
        }
        {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_ENABLED,
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_disk", "bits", 7)).build(b))
            );

            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(7, indexOptions.bits, 0.0F);
            assertNull(indexOptions.rescoreVector);
        }
        {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_DISABLED,
                fieldMapping(
                    b -> base.clone()
                        .indexOptions(
                            Map.of(
                                "type",
                                "bbq_disk",
                                "cluster_size",
                                1000,
                                "flat_index_threshold",
                                1500,
                                "default_visit_percentage",
                                5.0,
                                DenseVectorFieldMapper.RescoreVector.NAME,
                                Map.of("oversample", 2.0f)
                            )
                        )
                        .build(b)
                )
            );

            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(2F, indexOptions.rescoreVector.oversample(), 0.0F);
            assertEquals(1000, indexOptions.clusterSize);
            assertEquals(1500, indexOptions.getFlatIndexThreshold());
            assertEquals(5.0, indexOptions.defaultVisitPercentage, 0.0);
            assertEquals(1, indexOptions.bits, 0.0);
        }
        {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_DISABLED,
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_disk", "bits", 4)).build(b))
            );

            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(4, indexOptions.bits, 0.0F);
        }
        {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_DISABLED,
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_disk", "precondition", true)).build(b))
            );

            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertTrue(indexOptions.doPrecondition());
        }
    }

    public void testBBQDiskBitsOutOfByteRangeRejected() {
        var base = new DenseVectorMappingBuilder().dims(128).index(true).similarity(VectorSimilarity.DOT_PRODUCT);
        // these narrow to valid bits (1, 2, 4 and 7) as a byte, but are not valid themselves
        for (int bits : new int[] { 257, 258, 260, 263, -255 }) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(
                    EXPERIMENTAL_FEATURES_ENABLED,
                    fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_disk", "bits", bits)).build(b))
                )
            );
            assertThat(e.getMessage(), containsString("'bits' must be 1, 2, 4 or 7, got: " + bits));
        }
    }

    public void testAutoCalibrateParsing() throws IOException {
        CheckedBiConsumer<Object, IvfAutoCalibrationProfile, IOException> assertParsing = (autoCalibrate, expectedProfile) -> {
            String message = "auto_calibrate [" + autoCalibrate + "]";
            MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, autoCalibrateMapping(autoCalibrate));
            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(message, expectedProfile != IvfAutoCalibrationProfile.DISABLED, indexOptions.autoCalibrate());
            assertEquals(message, expectedProfile, indexOptions.autoCalibrationProfile());

            String mappingSource = mapperService.documentMapper().mappingSource().toString();
            if (autoCalibrate == null) {
                assertThat(message, mappingSource, not(containsString("auto_calibrate")));
            } else {
                String expectedSource = autoCalibrate instanceof String
                    ? "\"auto_calibrate\":\"" + autoCalibrate + "\""
                    : "\"auto_calibrate\":" + autoCalibrate;
                assertThat(message, mappingSource, containsString(expectedSource));
            }
        };

        assertParsing.accept(null, IvfAutoCalibrationProfile.ISO_SIZING);
        assertParsing.accept(true, IvfAutoCalibrationProfile.ISO_SIZING);
        assertParsing.accept(false, IvfAutoCalibrationProfile.DISABLED);
        for (IvfAutoCalibrationProfile profile : IvfAutoCalibrationProfile.values()) {
            assertParsing.accept(profile.toString(), profile);
        }
    }

    public void testBBQDiskAutoCalibrateIndexOptionMappingInteractions() throws IOException {
        final var baseMapping = new DenseVectorMappingBuilder().dims(128).index(true);
        final Map<String, Object> baseIndexOptionsMap = Map.of(
            "type",
            "bbq_disk",
            "bits",
            4,
            "precondition",
            false,
            "auto_calibrate",
            true,
            "rescore_vector",
            Map.of("oversample", 3f)
        );

        MapperService mapperService = createMapperService(
            EXPERIMENTAL_FEATURES_ENABLED,
            fieldMapping(b -> baseMapping.clone().indexOptions(baseIndexOptionsMap).build(b))
        );

        final Map<String, Object> twoBitIndexOptionsMap = Maps.copyMapWithAddedOrReplacedEntry(baseIndexOptionsMap, "bits", 2);
        merge(mapperService, fieldMapping(b -> baseMapping.clone().indexOptions(twoBitIndexOptionsMap).build(b)));
        DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
            mapperService,
            "field",
            DenseVectorFieldMapper.BBQIVFIndexOptions.class
        );
        assertEquals(Integer.valueOf(2), indexOptions.getBits());
        assertTrue(indexOptions.autoCalibrate());

        final Map<String, Object> oversampleFourIndexOptionsMap = Maps.copyMapWithAddedOrReplacedEntry(
            twoBitIndexOptionsMap,
            "rescore_vector",
            Map.of("oversample", 4f)
        );
        merge(mapperService, fieldMapping(b -> baseMapping.clone().indexOptions(oversampleFourIndexOptionsMap).build(b)));
        indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
        assertEquals(4f, indexOptions.rescoreVector.oversample(), 0f);

        final Map<String, Object> preconditionTrueIndexOptionsMap = Maps.copyMapWithAddedOrReplacedEntry(
            oversampleFourIndexOptionsMap,
            "precondition",
            true
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> baseMapping.clone().indexOptions(preconditionTrueIndexOptionsMap).build(b)))
        );
    }

    public void testAutoCalibrateDefaultEnabledProfile() throws IOException {
        IndexVersion qualityVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.DISK_BBQ_ES950_AUTO_CALIBRATE,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DISK_BBQ_AUTO_CALIBRATE_DEFAULT_ISO_SIZING)
        );
        IndexVersion isoSizingVersion = IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.DISK_BBQ_AUTO_CALIBRATE_DEFAULT_ISO_SIZING);
        List<Tuple<IndexVersion, IvfAutoCalibrationProfile>> testCases = List.of(
            Tuple.tuple(qualityVersion, IvfAutoCalibrationProfile.QUALITY),
            Tuple.tuple(isoSizingVersion, IvfAutoCalibrationProfile.ISO_SIZING)
        );

        for (Tuple<IndexVersion, IvfAutoCalibrationProfile> testCase : testCases) {
            IndexVersion version = testCase.v1();
            MapperService mapperService = createMapperService(version, EXPERIMENTAL_FEATURES_ENABLED, autoCalibrateMapping(true));
            assertEquals(
                testCase.v2(),
                getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
            );

            // The stored mapping keeps the boolean, so recovery must resolve it against the same index version
            String mappingSource = mapperService.documentMapper().mappingSource().string();
            assertThat(mappingSource, containsString("\"auto_calibrate\":true"));
            MapperService recovered = new TestMapperServiceBuilder().indexVersion(version).settings(EXPERIMENTAL_FEATURES_ENABLED).build();
            merge(recovered, MapperService.MergeReason.MAPPING_RECOVERY, mappingSource);
            assertEquals(
                testCase.v2(),
                getIndexOptions(recovered, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
            );
        }
    }

    public void testAutoCalibrateDefaultByIndexVersion() throws IOException {
        IndexVersion enabledByDefaultVersion = IndexVersions.DISK_BBQ_AUTO_CALIBRATE_ENABLE_BY_DEFAULT;
        IndexVersion lastDisabledByDefaultVersion = IndexVersionUtils.getPreviousVersion(enabledByDefaultVersion);
        List<Tuple<IndexVersion, IvfAutoCalibrationProfile>> testCases = List.of(
            Tuple.tuple(
                IndexVersionUtils.randomVersionBetween(IndexVersions.DISK_BBQ_ES950_AUTO_CALIBRATE, lastDisabledByDefaultVersion),
                IvfAutoCalibrationProfile.DISABLED
            ),
            Tuple.tuple(lastDisabledByDefaultVersion, IvfAutoCalibrationProfile.DISABLED),
            Tuple.tuple(enabledByDefaultVersion, IvfAutoCalibrationProfile.ISO_SIZING),
            Tuple.tuple(IndexVersionUtils.randomVersionOnOrAfter(enabledByDefaultVersion), IvfAutoCalibrationProfile.ISO_SIZING)
        );

        for (Tuple<IndexVersion, IvfAutoCalibrationProfile> testCase : testCases) {
            IndexVersion version = testCase.v1();
            IvfAutoCalibrationProfile expectedProfile = testCase.v2();
            String message = "index version [" + version + "]";
            MapperService mapperService = createMapperService(version, EXPERIMENTAL_FEATURES_ENABLED, autoCalibrateMapping(null));
            DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(message, expectedProfile, indexOptions.autoCalibrationProfile());
            assertEquals(message, expectedProfile != IvfAutoCalibrationProfile.DISABLED, indexOptions.autoCalibrate());

            // The default is not persisted, so recovery must re-derive it from the index version
            String mappingSource = mapperService.documentMapper().mappingSource().string();
            assertThat(message, mappingSource, not(containsString("auto_calibrate")));
            MapperService recovered = new TestMapperServiceBuilder().indexVersion(version).settings(EXPERIMENTAL_FEATURES_ENABLED).build();
            merge(recovered, MapperService.MergeReason.MAPPING_RECOVERY, mappingSource);
            assertEquals(
                message,
                expectedProfile,
                getIndexOptions(recovered, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
            );
        }
    }

    public void testAutoCalibrateMappingUpdates() throws IOException {
        List<Object> values = new ArrayList<>(Arrays.asList(null, true, "true", false, "false"));
        for (IvfAutoCalibrationProfile profile : IvfAutoCalibrationProfile.values()) {
            values.add(profile.toString());
        }

        List<IndexVersion> versions = new ArrayList<>();
        versions.add(IndexVersion.current());
        for (int i = 0; i < 20; i++) {
            versions.add(
                IndexVersionUtils.randomVersionBetween(
                    IndexVersions.DISK_BBQ_ES950_AUTO_CALIBRATE,
                    IndexVersionUtils.getPreviousVersion(IndexVersion.current())
                )
            );
        }

        for (IndexVersion version : versions) {
            for (int i = 0; i < 20; i++) {
                assertAutoCalibrateUpdate(version, randomFrom(values), randomFrom(values));
            }
        }
    }

    private void assertAutoCalibrateUpdate(IndexVersion version, Object from, Object to) throws IOException {
        String message = "index version [" + version + "], from [" + from + "] to [" + to + "]";
        DenseVectorAutoCalibrate expected = DenseVectorAutoCalibrate.parse(to, version, f -> true, "field");

        MapperService mapperService = createMapperService(version, EXPERIMENTAL_FEATURES_ENABLED, autoCalibrateMapping(from));
        merge(mapperService, autoCalibrateMapping(to));
        DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = getIndexOptions(
            mapperService,
            "field",
            DenseVectorFieldMapper.BBQIVFIndexOptions.class
        );
        assertEquals(message, expected.profile() != IvfAutoCalibrationProfile.DISABLED, indexOptions.autoCalibrate());
        assertEquals(message, expected.profile(), indexOptions.autoCalibrationProfile());

        String mappingSource = mapperService.documentMapper().mappingSource().toString();
        if (to == null) {
            assertThat(message, mappingSource, not(containsString("auto_calibrate")));
        } else {
            String expectedSource = to instanceof String ? "\"auto_calibrate\":\"" + to + "\"" : "\"auto_calibrate\":" + to;
            assertThat(message, mappingSource, containsString(expectedSource));
        }

        // Verify that the kNN query type produced by the field type matches the autocalibration state
        DenseVectorFieldType fieldType = getFieldType(mapperService, "field");
        Query knnQuery = fieldType.createKnnQuery(
            VectorData.fromFloats(randomFloatVector(fieldType.getVectorDimensions())),
            10,
            100,
            null,
            null,
            null,
            null,
            null,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            false
        );

        if (indexOptions.autoCalibrate()) {
            assertThat(knnQuery, instanceOf(IVFKnnFloatVectorQuery.class));
        } else {
            assertThat(knnQuery, instanceOf(RescoreKnnVectorQuery.class));
            assertThat(((RescoreKnnVectorQuery) knnQuery).innerQuery(), instanceOf(IVFKnnFloatVectorQuery.class));
        }
    }

    public void testAutoCalibrateProfilesRequireClusterFeature() throws IOException {
        final Supplier<MapperService> createMapperService = () -> new TestMapperServiceBuilder().settings(EXPERIMENTAL_FEATURES_ENABLED)
            .clusterSupportsFeature(f -> false)
            .build();

        {
            MapperService mapperService = createMapperService.get();
            XContentBuilder mapping = autoCalibrateMapping("quality");
            Exception e = expectThrows(MapperParsingException.class, () -> merge(mapperService, mapping));
            assertThat(e.getMessage(), containsString("'auto_calibrate' must be a boolean for field [field]"));

            // Recovery assumes all features are supported, so existing mappings that use profile names still load
            merge(mapperService, MapperService.MergeReason.MAPPING_RECOVERY, mapping);
            assertEquals(
                IvfAutoCalibrationProfile.QUALITY,
                getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
            );
        }

        // Boolean values always work
        for (Object enabled : List.of(true, false, "true", "false")) {
            MapperService mapperService = createMapperService.get();
            merge(mapperService, autoCalibrateMapping(enabled));
            assertEquals(
                Booleans.parseBoolean(enabled.toString()),
                getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrate()
            );
        }
    }

    public void testAutoCalibrateUpdateRequiresClusterFeature() throws IOException {
        // Only withhold the updatability feature so that profile names still parse
        final Supplier<MapperService> createMapperService = () -> new TestMapperServiceBuilder().settings(EXPERIMENTAL_FEATURES_ENABLED)
            .clusterSupportsFeature(f -> f != MapperFeatures.BBQ_DISK_UPDATABLE_AUTO_CALIBRATE)
            .build();

        // Values that don't change the profile are not updates
        {
            MapperService mapperService = createMapperService.get();
            merge(mapperService, autoCalibrateMapping(false));
            for (Object value : List.of(false, "false", "disabled")) {
                merge(mapperService, autoCalibrateMapping(value));
                assertEquals(
                    IvfAutoCalibrationProfile.DISABLED,
                    getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
                );
            }
        }

        // Updates from disabled, with the profile expected when using MAPPING_RECOVERY
        List<Tuple<Object, IvfAutoCalibrationProfile>> updates = List.of(
            Tuple.tuple(true, IvfAutoCalibrationProfile.ISO_SIZING),
            Tuple.tuple("true", IvfAutoCalibrationProfile.ISO_SIZING),
            Tuple.tuple("iso_sizing", IvfAutoCalibrationProfile.ISO_SIZING),
            Tuple.tuple("quality", IvfAutoCalibrationProfile.QUALITY)
        );
        for (Tuple<Object, IvfAutoCalibrationProfile> update : updates) {
            String message = "update to [" + update.v1() + "]";
            MapperService mapperService = createMapperService.get();
            merge(mapperService, autoCalibrateMapping(false));

            XContentBuilder mapping = autoCalibrateMapping(update.v1());
            Exception e = expectThrows(IllegalArgumentException.class, () -> merge(mapperService, mapping));
            assertThat(message, e.getMessage(), containsString("cannot update [auto_calibrate] until all nodes in the cluster support it"));

            // Recovery assumes all features are supported
            merge(mapperService, MapperService.MergeReason.MAPPING_RECOVERY, mapping);
            assertEquals(
                message,
                update.v2(),
                getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrationProfile()
            );
        }
    }

    public void testAutoCalibrateWithAsh() throws IOException {
        assumeAshFeatureFlagEnabled();

        // null means unset, which defaults to disabled for ash
        for (Object value : Arrays.asList(null, false, "disabled")) {
            MapperService mapperService = createMapperService(
                EXPERIMENTAL_FEATURES_ENABLED,
                autoCalibrateMapping(value, DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.ASH)
            );
            assertFalse(getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).autoCalibrate());
        }

        for (Object value : List.of(true, "quality", "iso_sizing")) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(
                    EXPERIMENTAL_FEATURES_ENABLED,
                    autoCalibrateMapping(value, DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.ASH)
                )
            );
            assertThat(e.getMessage(), containsString("'auto_calibrate' is not supported with 'quantization_type' 'ash'"));
        }
    }

    public void testAshBitsDerivedFromDimsWhenUnset() throws IOException {
        assumeAshFeatureFlagEnabled();

        // The bits for a dimension come from the ASH tier table, which IvfSegmentConfigTests pins; this only checks that the
        // mapper derives them from it and defaults the oversample for them. The dims straddle the current tier bounds, and
        // null dims are not known until the first document.
        for (Integer dims : Arrays.asList(null, 384, 511, 512, 2047, 2048, 2049, 3072)) {
            String message = "dims [" + dims + "]";
            int expectedBits = dims == null
                ? IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM
                : IvfSegmentConfig.AshConfig.defaultBitsPerDim(dims);
            MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(dims, null, null));
            var indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
            assertNull(message, indexOptions.getBits());
            assertNull(message, indexOptions.rescoreVector);

            // unset bits are derived when the field is written, so they must not be pinned in the mapping
            String mappingSource = mapperService.documentMapper().mappingSource().toString();
            assertThat(message, mappingSource, not(containsString("\"bits\"")));
            assertThat(message, mappingSource, not(containsString("rescore_vector")));

            assertEquals(message, expectedBits, indexOptions.resolve(dims).bits());
            assertDefaultRescoreVector(message, expectedBits, indexOptions.resolve(dims).rescoreVector());
            if (dims != null) {
                assertEquals(message, expectedBits, indexOptions.ashConfigResolver().resolve(dims).bitsPerDim());
            }

            // reparsing the stored mapping must keep the bits unset
            MapperService recovered = new TestMapperServiceBuilder().settings(EXPERIMENTAL_FEATURES_ENABLED).build();
            merge(recovered, MapperService.MergeReason.MAPPING_RECOVERY, mappingSource);
            assertNull(message, getIndexOptions(recovered, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).getBits());
        }
    }

    public void testAshRequiresExperimentalFeatures() throws IOException {
        assumeAshFeatureFlagEnabled();

        // ASH is not written without experimental features, so an ASH mapping is rejected rather than written with an OSQ format
        for (IndexVersion version : List.of(IndexVersions.DISK_BBQ_ES970_FORMAT, IndexVersion.current())) {
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(version, EXPERIMENTAL_FEATURES_DISABLED, ashMapping(3072, null, null))
            );
            assertThat(
                e.getMessage(),
                containsString("quantization_type 'ash' requires [" + IndexSettings.DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.getKey())
            );
        }

        MapperService ashService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(3072, null, null));
        assertTrue(getIndexOptions(ashService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class).usesAshFormat());
    }

    public void testAshConfiguredBitsAreRespected() throws IOException {
        assumeAshFeatureFlagEnabled();

        for (Integer dims : Arrays.asList(null, 384, 3072)) {
            String message = "dims [" + dims + "]";
            MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(dims, 2, null));
            var indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
            assertEquals(message, Integer.valueOf(2), indexOptions.getBits());
            assertEquals(message, 2, indexOptions.resolve(dims).bits());
            assertEquals(message, 1.5f, indexOptions.resolve(dims).rescoreVector().oversample(), 0f);
            assertThat(message, mapperService.documentMapper().mappingSource().toString(), containsString("\"bits\":2"));
            if (dims != null) {
                assertEquals(message, 2, indexOptions.ashConfigResolver().resolve(dims).bitsPerDim());
            }
        }
    }

    public void testAshBitsCanBeSetAndUnsetByMappingUpdate() throws IOException {
        assumeAshFeatureFlagEnabled();

        int dims = 3072;
        int derivedBits = IvfSegmentConfig.AshConfig.defaultBitsPerDim(dims);
        MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(dims, null, null));
        var indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
        assertNull(indexOptions.getBits());
        assertEquals(derivedBits, indexOptions.resolve(dims).bits());
        assertDefaultRescoreVector("derived", derivedBits, indexOptions.resolve(dims).rescoreVector());

        // setting the bits pins them, and with them the default oversample for those bits, in the mapping
        merge(mapperService, ashMapping(dims, 2, null));
        indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
        assertEquals(Integer.valueOf(2), indexOptions.getBits());
        assertEquals(2, indexOptions.resolve(dims).bits());
        assertEquals(1.5f, indexOptions.resolve(dims).rescoreVector().oversample(), 0f);
        String mappingSource = mapperService.documentMapper().mappingSource().toString();
        assertThat(mappingSource, containsString("\"bits\":2"));
        assertThat(mappingSource, containsString("\"rescore_vector\":{\"oversample\":1.5}"));

        // leaving them out again goes back to deriving them from the dimension
        merge(mapperService, ashMapping(dims, null, null));
        indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
        assertNull(indexOptions.getBits());
        assertNull(indexOptions.rescoreVector);
        assertEquals(derivedBits, indexOptions.resolve(dims).bits());
        mappingSource = mapperService.documentMapper().mappingSource().toString();
        assertThat(mappingSource, not(containsString("\"bits\"")));
        assertThat(mappingSource, not(containsString("rescore_vector")));
    }

    public void testAshConfiguredRescoreVectorIsRespectedWithDerivedBits() throws IOException {
        assumeAshFeatureFlagEnabled();

        MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(3072, null, 2.5f));
        var indexOptions = getIndexOptions(mapperService, "field", DenseVectorFieldMapper.BBQIVFIndexOptions.class);
        assertNull(indexOptions.getBits());
        assertEquals(IvfSegmentConfig.AshConfig.defaultBitsPerDim(3072), indexOptions.resolve(3072).bits());
        assertEquals(2.5f, indexOptions.resolve(3072).rescoreVector().oversample(), 0f);
    }

    public void testAshDerivedBitsFollowDynamicDims() throws IOException {
        assumeAshFeatureFlagEnabled();

        MapperService mapperService = createMapperService(EXPERIMENTAL_FEATURES_ENABLED, ashMapping(null, null, null));
        float[] vector = new float[3072];
        Arrays.fill(vector, 0.5f);
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", vector)));
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_UPDATE, doc.dynamicMappingsUpdate().toString());

        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertEquals(3072, mapper.fieldType().getVectorDimensions());
        var indexOptions = (DenseVectorFieldMapper.BBQIVFIndexOptions) mapper.fieldType().getIndexOptions();
        assertNull(indexOptions.getBits());
        assertEquals(
            IvfSegmentConfig.AshConfig.defaultBitsPerDim(3072),
            indexOptions.resolve(mapper.fieldType().getVectorDimensions()).bits()
        );
        assertThat(mapperService.documentMapper().mappingSource().toString(), not(containsString("\"bits\"")));
    }

    /**
     * Asserts that {@code rescoreVector} is the oversample the mapper defaults for {@code bits}: 3x for 1 bit, 1.5x for 2
     * bits and none above that.
     */
    private static void assertDefaultRescoreVector(String message, int bits, @Nullable DenseVectorFieldMapper.RescoreVector rescoreVector) {
        switch (bits) {
            case 1 -> assertEquals(message, DenseVectorFieldMapper.DEFAULT_OVERSAMPLE, rescoreVector.oversample(), 0f);
            case 2 -> assertEquals(message, 1.5f, rescoreVector.oversample(), 0f);
            case 4 -> assertNull(message, rescoreVector);
            default -> throw new AssertionError("unexpected ASH bits [" + bits + "]");
        }
    }

    private static XContentBuilder ashMapping(@Nullable Integer dims, @Nullable Integer bits, @Nullable Float oversample)
        throws IOException {
        return fieldMapping(b -> {
            b.field("type", "dense_vector");
            if (dims != null) {
                b.field("dims", dims);
            }
            b.field("index", true).field("similarity", "cosine");
            b.startObject("index_options").field("type", "bbq_disk").field("quantization_type", "ash");
            if (bits != null) {
                b.field("bits", bits);
            }
            if (oversample != null) {
                b.startObject("rescore_vector").field("oversample", oversample).endObject();
            }
            b.endObject();
        });
    }

    private static XContentBuilder autoCalibrateMapping(@Nullable Object autoCalibrate) throws IOException {
        return autoCalibrateMapping(autoCalibrate, DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.OSQ);
    }

    private static XContentBuilder autoCalibrateMapping(
        @Nullable Object autoCalibrate,
        DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType quantizationType
    ) throws IOException {
        Map<String, Object> indexOptions = new HashMap<>();
        indexOptions.put("type", "bbq_disk");
        if (quantizationType != DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.OSQ) {
            indexOptions.put("quantization_type", quantizationType.toString());
        }
        if (autoCalibrate != null) {
            indexOptions.put("auto_calibrate", autoCalibrate);
        }
        return fieldMapping(
            b -> new DenseVectorMappingBuilder().dims(128)
                .index(true)
                .similarity(VectorSimilarity.COSINE)  // Use cosine similarity so unit vectors are not required
                .indexOptions(indexOptions)
                .build(b)
        );
    }

    public void testBBQDiskByteRejectedOnPre97Index() throws IOException {
        IndexVersion preByteVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DISK_BBQ_ES970_FORMAT);
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                preByteVersion,
                fieldMapping(
                    b -> b.field("type", "dense_vector")
                        .field("element_type", "byte")
                        .field("dims", 8)
                        .field("index", true)
                        .field("similarity", "dot_product")
                        .startObject("index_options")
                        .field("type", "bbq_disk")
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[element_type] [byte] is not supported with index type [bbq_disk]"));
        assertThat(e.getMessage(), containsString("on indices created before version"));
    }

    public void testBBQDiskByteAcceptedOn97Index() throws IOException {
        MapperService mapperService = createMapperService(
            IndexVersions.DISK_BBQ_ES970_FORMAT,
            fieldMapping(
                b -> b.field("type", "dense_vector")
                    .field("element_type", "byte")
                    .field("dims", 8)
                    .field("index", true)
                    .field("similarity", "dot_product")
                    .startObject("index_options")
                    .field("type", "bbq_disk")
                    .endObject()
            )
        );
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertEquals(ElementType.BYTE, mapper.fieldType().getElementType());
    }

    /**
     * Without the DiskBBQ plugin, building the codec of a byte {@code bbq_disk} field must reach the license enforcement, not trip the
     * element type assertion of the format selection.
     */
    public void testBBQDiskByteVectorsFormatRequiresDiskBBQPlugin() throws IOException {
        MapperService mapperService = createMapperService(
            IndexVersions.DISK_BBQ_ES970_FORMAT,
            fieldMapping(
                b -> b.field("type", "dense_vector")
                    .field("element_type", "byte")
                    .field("dims", 8)
                    .field("index", true)
                    .field("similarity", "dot_product")
                    .startObject("index_options")
                    .field("type", "bbq_disk")
                    .endObject()
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        PerFieldMapperCodec codec = (PerFieldMapperCodec) codecService.codec("default");
        ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> codec.getKnnVectorsFormatForField("field")
        );
        assertThat(e.getMessage(), containsString("current license is non-compliant for [bbq_disk]"));
    }

    /**
     * Byte vectors cannot be normalized, so unlike float vectors they would reach the IVF writer as cosine, which it rejects:
     * an explicit cosine must be rejected rather than accepted and then fail every document, and the default must not be cosine.
     */
    public void testBBQDiskByteVectorsRejectCosine() throws IOException {
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                IndexVersions.DISK_BBQ_ES970_FORMAT,
                fieldMapping(
                    b -> b.field("type", "dense_vector")
                        .field("element_type", "byte")
                        .field("dims", 8)
                        .field("index", true)
                        .field("similarity", "cosine")
                        .startObject("index_options")
                        .field("type", "bbq_disk")
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[similarity] [cosine] is not supported with [element_type] [byte]"));
        for (String similarity : new String[] { "dot_product", "l2_norm", "max_inner_product" }) {
            createMapperService(
                IndexVersions.DISK_BBQ_ES970_FORMAT,
                fieldMapping(
                    b -> b.field("type", "dense_vector")
                        .field("element_type", "byte")
                        .field("dims", 8)
                        .field("index", true)
                        .field("similarity", similarity)
                        .startObject("index_options")
                        .field("type", "bbq_disk")
                        .endObject()
                )
            );
        }
    }

    public void testBBQDiskByteVectorsDefaultSimilarity() throws IOException {
        MapperService mapperService = createMapperService(
            IndexVersions.DISK_BBQ_ES970_FORMAT,
            fieldMapping(
                b -> b.field("type", "dense_vector")
                    .field("element_type", "byte")
                    .field("dims", 8)
                    .field("index", true)
                    .startObject("index_options")
                    .field("type", "bbq_disk")
                    .endObject()
            )
        );
        DenseVectorFieldMapper.DenseVectorFieldType fieldType = (DenseVectorFieldMapper.DenseVectorFieldType) mapperService.fieldType(
            "field"
        );
        assertEquals(VectorSimilarity.DOT_PRODUCT, fieldType.getSimilarity());
        // the default of the other index types is unchanged
        MapperService hnsw = createMapperService(
            IndexVersions.DISK_BBQ_ES970_FORMAT,
            fieldMapping(
                b -> b.field("type", "dense_vector")
                    .field("element_type", "byte")
                    .field("dims", 8)
                    .field("index", true)
                    .startObject("index_options")
                    .field("type", "hnsw")
                    .endObject()
            )
        );
        assertEquals(VectorSimilarity.COSINE, ((DenseVectorFieldMapper.DenseVectorFieldType) hnsw.fieldType("field")).getSimilarity());
    }

    public void testBBQDiskAshRejectedOnPre97Index() throws IOException {
        assumeAshFeatureFlagEnabled();
        IndexVersion preAshVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DISK_BBQ_ES970_FORMAT);
        Exception e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                preAshVersion,
                fieldMapping(
                    b -> b.field("type", "dense_vector")
                        .field("dims", 64)
                        .field("index", true)
                        .field("similarity", "max_inner_product")
                        .startObject("index_options")
                        .field("type", "bbq_disk")
                        .field("quantization_type", "ash")
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("quantization_type 'ash' is not supported on indices created before version"));
    }

    public void testBBQDiskAshAcceptedOn97Index() throws IOException {
        assumeAshFeatureFlagEnabled();
        MapperService mapperService = createMapperService(
            IndexVersions.DISK_BBQ_ES970_FORMAT,
            EXPERIMENTAL_FEATURES_ENABLED,
            fieldMapping(
                b -> b.field("type", "dense_vector")
                    .field("dims", 64)
                    .field("index", true)
                    .field("similarity", "max_inner_product")
                    .startObject("index_options")
                    .field("type", "bbq_disk")
                    .field("quantization_type", "ash")
                    .endObject()
            )
        );
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = (DenseVectorFieldMapper.BBQIVFIndexOptions) mapper.fieldType()
            .getIndexOptions();
        assertEquals(DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.ASH, indexOptions.getQuantizationType());
    }

    /** For tests of ASH itself: skipped where its feature flag is off, as in a release build, where {@link #testAshAvailability} runs. */
    private static void assumeAshFeatureFlagEnabled() {
        assumeTrue("ash requires its feature flag", DenseVectorFieldMapper.BBQIVFIndexOptions.ASH_QUANTIZATION_FEATURE_FLAG.isEnabled());
    }

    /**
     * Whether an {@code ash} mapping is accepted, and written with the ASH format, by the ASH feature flag, the experimental
     * features and the version of the index. The flag cannot be flipped within a JVM, so this runs against its state in the current
     * build: on in snapshot builds, off in release builds unless {@code es.ash_quantization_feature_flag_enabled} is set.
     */
    public void testAshAvailability() throws IOException {
        final boolean flagEnabled = DenseVectorFieldMapper.BBQIVFIndexOptions.ASH_QUANTIZATION_FEATURE_FLAG.isEnabled();
        final IndexVersion preAshVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.DISK_BBQ_ES970_FORMAT);
        for (IndexVersion version : List.of(preAshVersion, IndexVersions.DISK_BBQ_ES970_FORMAT)) {
            for (boolean experimentalFeatures : new boolean[] { true, false }) {
                String scenario = "flag ["
                    + flagEnabled
                    + "], experimental features ["
                    + experimentalFeatures
                    + "], version ["
                    + version
                    + "]";
                Settings settings = experimentalFeatures ? EXPERIMENTAL_FEATURES_ENABLED : EXPERIMENTAL_FEATURES_DISABLED;
                if (flagEnabled == false) {
                    // without the flag, quantization_type is not a parameter of bbq_disk at all
                    MapperParsingException e = expectThrows(
                        MapperParsingException.class,
                        scenario,
                        () -> createMapperService(version, settings, ashMapping(64, null, null))
                    );
                    assertThat(scenario, e.getMessage(), containsString("quantization_type"));
                } else if (version.before(IndexVersions.DISK_BBQ_ES970_FORMAT)) {
                    MapperParsingException e = expectThrows(
                        MapperParsingException.class,
                        scenario,
                        () -> createMapperService(version, settings, ashMapping(64, null, null))
                    );
                    assertThat(
                        scenario,
                        e.getMessage(),
                        containsString("quantization_type 'ash' is not supported on indices created before")
                    );
                } else if (experimentalFeatures == false) {
                    MapperParsingException e = expectThrows(
                        MapperParsingException.class,
                        scenario,
                        () -> createMapperService(version, settings, ashMapping(64, null, null))
                    );
                    assertThat(scenario, e.getMessage(), containsString("quantization_type 'ash' requires"));
                } else {
                    var indexOptions = getIndexOptions(
                        createMapperService(version, settings, ashMapping(64, null, null)),
                        "field",
                        DenseVectorFieldMapper.BBQIVFIndexOptions.class
                    );
                    assertEquals(
                        scenario,
                        DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.ASH,
                        indexOptions.getQuantizationType()
                    );
                    assertTrue(scenario, indexOptions.usesAshFormat());
                }
            }
        }
    }

    /** Without the ASH feature flag, a {@code bbq_disk} field that does not ask for ASH is unaffected. */
    public void testBBQDiskWithoutAshIsUnaffectedByAshFeatureFlag() throws IOException {
        for (Settings settings : List.of(EXPERIMENTAL_FEATURES_ENABLED, EXPERIMENTAL_FEATURES_DISABLED)) {
            var indexOptions = getIndexOptions(
                createMapperService(
                    IndexVersions.DISK_BBQ_ES970_FORMAT,
                    settings,
                    fieldMapping(
                        b -> b.field("type", "dense_vector")
                            .field("dims", 64)
                            .field("index", true)
                            .field("similarity", "dot_product")
                            .startObject("index_options")
                            .field("type", "bbq_disk")
                            .endObject()
                    )
                ),
                "field",
                DenseVectorFieldMapper.BBQIVFIndexOptions.class
            );
            assertEquals(DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.OSQ, indexOptions.getQuantizationType());
            assertFalse(indexOptions.usesAshFormat());
        }
    }

    public void testRescoreVectorForNonQuantized() {
        for (String indexType : List.of("hnsw", "flat")) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().index(true)
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", 1.5f)))
                            .build(b)
                    )
                )
            );
            e.getMessage().contains("Mapping definition for [field] has unsupported parameters:");
        }
    }

    public void testRescoreVectorOldIndexVersion() {
        IndexVersion incompatibleVersion = randomFrom(
            IndexVersionUtils.randomVersionBetween(
                IndexVersionUtils.getLowestReadCompatibleVersion(),
                IndexVersionUtils.getPreviousVersion(IndexVersions.ADD_RESCORE_PARAMS_TO_QUANTIZED_VECTORS_BACKPORT_8_X)
            ),
            IndexVersionUtils.randomVersionBetween(
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0,
                IndexVersionUtils.getPreviousVersion(IndexVersions.ADD_RESCORE_PARAMS_TO_QUANTIZED_VECTORS)
            )
        );
        for (String indexType : List.of("int8_hnsw", "int8_flat", "int4_hnsw", "int4_flat", "bbq_hnsw", "bbq_flat")) {
            expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    incompatibleVersion,
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().index(true)
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", 1.5f)))
                            .build(b)
                    )
                )
            );
        }
    }

    public void testRescoreZeroVectorOldIndexVersion() {
        IndexVersion incompatibleVersion = randomFrom(
            IndexVersionUtils.randomVersionBetween(
                IndexVersionUtils.getLowestReadCompatibleVersion(),
                IndexVersionUtils.getPreviousVersion(IndexVersions.RESCORE_PARAMS_ALLOW_ZERO_TO_QUANTIZED_VECTORS_BACKPORT_8_X)
            ),
            IndexVersionUtils.randomVersionBetween(
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0,
                IndexVersionUtils.getPreviousVersion(IndexVersions.RESCORE_PARAMS_ALLOW_ZERO_TO_QUANTIZED_VECTORS)
            )
        );
        for (String indexType : List.of("int8_hnsw", "int8_flat", "int4_hnsw", "int4_flat", "bbq_hnsw", "bbq_flat")) {
            expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    incompatibleVersion,
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().index(true)
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", 0f)))
                            .build(b)
                    )
                )
            );
        }
    }

    public void testInvalidRescoreVector() {
        var base = new DenseVectorMappingBuilder().index(true);
        for (String indexType : List.of("int8_hnsw", "int8_flat", "int4_hnsw", "int4_flat", "bbq_hnsw", "bbq_flat")) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> base.clone()
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("foo", 1.5f)))
                            .build(b)
                    )
                )
            );
            e.getMessage().contains("Invalid rescore_vector value. Missing required field oversample");
            e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> base.clone()
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", "foo")))
                            .build(b)
                    )
                )
            );
            e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> base.clone()
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", 0.1f)))
                            .build(b)
                    )
                )
            );
            e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> base.clone()
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of()))
                            .build(b)
                    )
                )
            );
            e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> base.clone()
                            .indexOptions(Map.of("type", indexType, DenseVectorFieldMapper.RescoreVector.NAME, Map.of("oversample", 10.1f)))
                            .build(b)
                    )
                )
            );
        }
    }

    public void testDefaultOversampleValue() throws IOException {
        var base = new DenseVectorMappingBuilder().dims(128).index(true).similarity(VectorSimilarity.DOT_PRODUCT);
        {
            MapperService mapperService = createMapperService(
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_hnsw")).build(b))
            );

            DenseVectorFieldMapper.BBQHnswIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQHnswIndexOptions.class
            );
            assertEquals(3.0F, indexOptions.rescoreVector.oversample(), 0.0F);
        }
        {
            MapperService mapperService = createMapperService(
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "bbq_flat")).build(b))
            );

            DenseVectorFieldMapper.BBQFlatIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.BBQFlatIndexOptions.class
            );
            assertEquals(3.0F, indexOptions.rescoreVector.oversample(), 0.0F);
        }
        {
            MapperService mapperService = createMapperService(
                fieldMapping(b -> base.clone().indexOptions(Map.of("type", "int8_hnsw")).build(b))
            );

            DenseVectorFieldMapper.Int8HnswIndexOptions indexOptions = getIndexOptions(
                mapperService,
                "field",
                DenseVectorFieldMapper.Int8HnswIndexOptions.class
            );
            assertNull(indexOptions.rescoreVector);
        }
    }

    /**
     * Discovering the dimensions of a field updates the mapping of a field that is already mapped. The update has to restate the
     * field, so that merging it does not reset the parameters, such as {@code index}, that can not be updated.
     */
    public void testDimensionsUpdateRestatesTheField() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "dense_vector").field("index", false)));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", 1.0f, 2.0f, 3.0f)));
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_AUTO_UPDATE, doc.dynamicMappingsUpdate().string());

        String mapping = mapperService.documentMapper().mappingSource().string();
        assertThat(mapping, containsString("\"dims\":3"));
        assertThat(mapping, containsString("\"index\":false"));
    }

    /**
     * A field that a dynamic template creates has no dimensions either, and learns them from the document that creates it, which is
     * before the field is part of the stored mapping.
     */
    public void testDimensionsOfAFieldFromADynamicTemplate() throws IOException {
        MapperService mapperService = createMapperService(topMapping(b -> {
            b.startArray("dynamic_templates");
            b.startObject().startObject("vectors");
            b.field("match", "vec*");
            b.startObject("mapping").field("type", "dense_vector").endObject();
            b.endObject().endObject();
            b.endArray();
        }));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("vec", 1.0f, 2.0f, 3.0f)));
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_AUTO_UPDATE, doc.dynamicMappingsUpdate().string());

        assertThat(mapperService.documentMapper().mappingSource().string(), containsString("\"dims\":3"));
    }

    public void testVectorsOfTheSameLengthInNestedObjectsFixTheDimensions() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("vec").field("type", "dense_vector").endObject();
            b.endObject().endObject();
        }));

        ParsedDocument doc = mapperService.documentMapper()
            .parse(
                source(
                    b -> b.startArray("n")
                        .startObject()
                        .array("vec", 1.0f, 2.0f, 3.0f)
                        .endObject()
                        .startObject()
                        .array("vec", 4.0f, 5.0f, 6.0f)
                        .endObject()
                        .endArray()
                )
            );
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_AUTO_UPDATE, doc.dynamicMappingsUpdate().string());

        assertThat(mapperService.documentMapper().mappingSource().string(), containsString("\"dims\":3"));
    }

    /**
     * Each vector of a document tells the field its dimensions, and they must agree before any of them is fixed in the mapping.
     */
    public void testVectorsOfDifferentLengthsInNestedObjectsAreRejected() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("vec").field("type", "dense_vector").endObject();
            b.endObject().endObject();
        }));

        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapperService.documentMapper()
                .parse(
                    source(
                        b -> b.startArray("n")
                            .startObject()
                            .array("vec", 1.0f, 2.0f)
                            .endObject()
                            .startObject()
                            .array("vec", 1.0f, 2.0f, 3.0f)
                            .endObject()
                            .endArray()
                    )
                )
        );
        assertThat(e.getMessage(), containsString("different dimensions"));
    }

    /**
     * The byte length of an encoded vector doesn't determine its dimensions, e.g. a float field accepts both float32 and
     * bfloat16 encodings, so a field without dimensions rejects an encoded vector rather than guessing them.
     */
    public void testEncodedVectorWithoutDimensionsIsRejected() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::dimensionlessMapping));
        Object encoded = switch (elementType) {
            case FLOAT, BFLOAT16 -> getSampleValueForDocument(true);
            // byte and bit fields also accept hex
            case BYTE, BIT -> randomBoolean()
                ? getSampleValueForDocument(true)
                : HexFormat.of().formatHex(randomByteArrayOfLength(elementType.vectorLength(dims)));
        };

        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapperService.documentMapper().parse(source(b -> b.field("field", encoded)))
        );
        assertThat(
            e.getMessage(),
            containsString("Field [field] of type [dense_vector] has no [dims] and cannot infer them from an encoded vector")
        );
    }

    /**
     * Indices created before encoded vectors required dimensions keep inferring them from the decoded byte length.
     */
    public void testEncodedVectorInfersDimensionsOnOlderIndices() throws IOException {
        IndexVersion version = IndexVersionUtils.getPreviousVersion(IndexVersions.DENSE_VECTOR_ENCODED_VECTOR_REQUIRES_DIMS);
        MapperService mapperService = createMapperService(version, fieldMapping(this::dimensionlessMapping));
        Object encoded = switch (elementType) {
            // older indices infer the dimensions of float and bfloat16 fields assuming float32 values
            case FLOAT, BFLOAT16 -> {
                ByteBuffer buffer = ByteBuffer.allocate(Float.BYTES * dims);
                buffer.asFloatBuffer().put(randomNormalizedVector(dims));
                yield Base64.getEncoder().encodeToString(buffer.array());
            }
            case BYTE, BIT -> getSampleValueForDocument(true);
        };

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", encoded)));
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_AUTO_UPDATE, doc.dynamicMappingsUpdate().string());

        assertThat(((DenseVectorFieldType) mapperService.fieldType("field")).getVectorDimensions(), equalTo(dims));
    }

    /**
     * Indexing an array of numbers first, as the error for an encoded vector suggests, lets later documents use encoded vectors.
     */
    public void testEncodedVectorIsAcceptedOnceDimensionsAreInferredFromAnArray() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::dimensionlessMapping));

        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", getSampleValueForDocument(false))));
        assertNotNull(doc.dynamicMappingsUpdate());
        merge(mapperService, MapperService.MergeReason.MAPPING_AUTO_UPDATE, doc.dynamicMappingsUpdate().string());
        assertThat(((DenseVectorFieldType) mapperService.fieldType("field")).getVectorDimensions(), equalTo(dims));

        doc = mapperService.documentMapper().parse(source(b -> b.field("field", getSampleValueForDocument(true))));
        assertNull(doc.dynamicMappingsUpdate());
        assertThat(doc.rootDoc().getFields("field"), hasSize(1));
    }

    private void dimensionlessMapping(XContentBuilder b) throws IOException {
        var mapping = new DenseVectorMappingBuilder().index(indexed);
        if (elementType != ElementType.FLOAT) {
            mapping.elementType(elementType);
        }
        mapping.build(b);
    }

    /**
     * Peer recovery may load a leaf's vectors on a different thread than the one that opened the leaf (#166191).
     */
    public void testSyntheticVectorsLoaderLeafUsedOnAnotherThread() throws Exception {
        var settings = Settings.builder().put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "dense_vector").field("dims", 4).field("index", true).field("similarity", "l2_norm"))
        );
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.array("field", 1f, 2f, 3f, 4f)));

        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), reader -> {
            SourceLoader.SyntheticVectorsLoader loader = mapperService.mappingLookup().syntheticVectorsLoader(null);
            PlainActionFuture<SourceLoader.SyntheticVectorsLoader.Leaf> leafFuture = new PlainActionFuture<>();

            Thread thread = new Thread(() -> ActionListener.completeWith(leafFuture, () -> loader.leaf(reader.leaves().get(0))));
            thread.start();
            SourceLoader.SyntheticVectorsLoader.Leaf leaf = safeGet(leafFuture);
            safeJoin(thread);

            List<SourceLoader.SyntheticVectorPatch> patches = new ArrayList<>();
            leaf.load(0, patches);
            assertThat(patches, equalTo(List.of(new SourceLoader.LeafSyntheticVectorPath("field", List.of(1f, 2f, 3f, 4f)))));
        });
    }

    public void testDims() {
        {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(fieldMapping(b -> new DenseVectorMappingBuilder().dims(0).build(b)))
            );
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: " + "The number of dimensions should be in the range [1, 4096] but was [0]")
            );
        }
        // test max limit for non-indexed vectors
        {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(fieldMapping(b -> new DenseVectorMappingBuilder().dims(5000).build(b)))
            );
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: " + "The number of dimensions should be in the range [1, 4096] but was [5000]")
            );
        }
        // test max limit for indexed vectors
        {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(fieldMapping(b -> new DenseVectorMappingBuilder().dims(5000).index(true).build(b)))
            );
            assertThat(
                e.getMessage(),
                equalTo("Failed to parse mapping: " + "The number of dimensions should be in the range [1, 4096] but was [5000]")
            );
        }
    }

    public void testMergeDims() throws IOException {
        XContentBuilder mapping = fieldMapping(b -> new DenseVectorMappingBuilder().build(b));
        MapperService mapperService = createMapperService(mapping);

        mapping = fieldMapping(
            b -> new DenseVectorMappingBuilder().dims(dims)
                .index(true)
                .similarity(VectorSimilarity.COSINE)
                .indexOptions(Map.of("type", "int8_hnsw", "m", 16, "ef_construction", 100))
                .build(b)
        );
        merge(mapperService, mapping);
        assertEquals(
            XContentHelper.convertToMap(BytesReference.bytes(mapping), false, mapping.contentType()).v2(),
            XContentHelper.convertToMap(mapperService.documentMapper().mappingSource().uncompressed(), false, mapping.contentType()).v2()
        );
    }

    public void testLargeDimsBit() throws IOException {
        createMapperService(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(1024 * Byte.SIZE).elementType(ElementType.BIT).build(b))
        );
    }

    public void testDefaults() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).build(b)));

        testIndexedVector(VectorSimilarity.COSINE, mapper);
    }

    public void testDefaultElementTypeUnderVectordbDocumentIndexMode() throws Exception {
        Settings settings = new DenseVectorTestSettingsBuilder().indexMode(IndexMode.VECTORDB_DOCUMENT).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> new DenseVectorMappingBuilder().dims(8).build(b)));
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertEquals(ElementType.BFLOAT16, mapper.fieldType().getElementType());
    }

    public void testExplicitElementTypeOverridesVectordbDocumentModeDefault() throws Exception {
        Settings settings = new DenseVectorTestSettingsBuilder().indexMode(IndexMode.VECTORDB_DOCUMENT).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(8).elementType(ElementType.FLOAT).build(b))
        );
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertEquals(ElementType.FLOAT, mapper.fieldType().getElementType());
    }

    public void testDefaultsUnderVectordbColumnarIndexMode() throws Exception {
        Settings settings = new DenseVectorTestSettingsBuilder().indexMode(IndexMode.VECTORDB_COLUMNAR).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> new DenseVectorMappingBuilder().dims(8).build(b)));
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertEquals(ElementType.BFLOAT16, mapper.fieldType().getElementType());
        assertTrue(mapper.fieldType().isSearchable());
    }

    public void testExplicitElementTypeOverridesVectordbColumnarModeDefault() throws Exception {
        Settings settings = new DenseVectorTestSettingsBuilder().indexMode(IndexMode.VECTORDB_COLUMNAR).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(8).elementType(ElementType.FLOAT).build(b))
        );
        DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.mappingLookup().getMapper("field");
        assertEquals(ElementType.FLOAT, mapper.fieldType().getElementType());
        assertTrue(mapper.fieldType().isSearchable());
    }

    public void testIndexedVector() throws Exception {
        VectorSimilarity similarity = RandomPicks.randomFrom(random(), VectorSimilarity.values());
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).similarity(similarity).build(b))
        );

        testIndexedVector(similarity, mapper);
    }

    private void testIndexedVector(VectorSimilarity similarity, DocumentMapper mapper) throws Exception {

        float[] vector = { -0.5f, 0.5f, 0.7071f };
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));

        List<IndexableField> fields = doc1.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnFloatVectorField.class));

        KnnFloatVectorField vectorField = (KnnFloatVectorField) fields.get(0);
        assertArrayEquals("Parsed vector is not equal to original.", vector, vectorField.vectorValue(), 0.001f);
        assertEquals(
            similarity.vectorSimilarityFunction(IndexVersion.current(), ElementType.FLOAT),
            vectorField.fieldType().vectorSimilarityFunction()
        );
    }

    public void testNonIndexedVector() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(false).build(b)));

        float[] validVector = { -12.1f, 100.7f, -4 };
        double dotProduct = 0.0f;
        for (float value : validVector) {
            dotProduct += value * value;
        }
        float expectedMagnitude = (float) Math.sqrt(dotProduct);
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", validVector)));

        List<IndexableField> fields = doc1.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(BinaryDocValuesField.class));
        // assert that after decoding the indexed value is equal to expected
        BytesRef vectorBR = fields.get(0).binaryValue();
        float[] decodedValues = decodeDenseVector(IndexVersion.current(), vectorBR);
        float decodedMagnitude = VectorEncoderDecoder.decodeMagnitude(IndexVersion.current(), vectorBR);
        assertEquals(expectedMagnitude, decodedMagnitude, 0.001f);
        assertArrayEquals("Decoded dense vector values is not equal to the indexed one.", validVector, decodedValues, 0.001f);
    }

    /**
     * A {@code bfloat16} vector with {@code index: false} is stored in binary doc values, whose byte order is chosen by index
     * version - see {@link DenseVectorFieldMapper#LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION}. The decode path must apply the same
     * rule, otherwise every component reads back byte-swapped on indices created before that version.
     */
    public void testNonIndexedBFloat16Vector() throws Exception {
        // Every component is exactly representable in bfloat16, so the assertions can be exact and the byte order unambiguous
        float[] vector = { 1.5f, 2.0f, -3.25f };
        float expectedMagnitude = (float) Math.sqrt(1.5f * 1.5f + 2.0f * 2.0f + 3.25f * 3.25f);

        for (IndexVersion indexVersion : List.of(
            IndexVersionUtils.randomVersionBetween(
                IndexVersionUtils.getLowestWriteCompatibleVersion(),
                IndexVersionUtils.getPreviousVersion(DenseVectorFieldMapper.LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION)
            ),
            IndexVersionUtils.randomVersionBetween(DenseVectorFieldMapper.LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION, IndexVersion.current())
        )) {
            String message = "index version [" + indexVersion + "]";
            DocumentMapper mapper = createDocumentMapper(
                indexVersion,
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(vector.length).index(false).elementType(ElementType.BFLOAT16).build(b)
                )
            );
            ParsedDocument doc = mapper.parse(source(b -> b.array("field", vector)));

            List<IndexableField> fields = doc.rootDoc().getFields("field");
            assertThat(message, fields, hasSize(1));
            assertThat(message, fields.get(0), instanceOf(BinaryDocValuesField.class));

            BytesRef vectorBR = fields.get(0).binaryValue();
            float[] decoded = new float[vector.length];
            VectorEncoderDecoder.decodeBFloat16DenseVector(indexVersion, vectorBR, decoded);
            assertArrayEquals(message, vector, decoded, 0f);
            assertThat(message, VectorEncoderDecoder.decodeMagnitude(indexVersion, vectorBR), equalTo(expectedMagnitude));
        }
    }

    public void testIndexedByteVector() throws Exception {
        VectorSimilarity similarity = RandomPicks.randomFrom(random(), VectorSimilarity.values());
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(3).index(true).similarity(similarity).elementType(ElementType.BYTE).build(b)
            )
        );

        byte[] vector = { (byte) -1, (byte) 1, (byte) 127 };
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));

        List<IndexableField> fields = doc1.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnByteVectorField.class));

        KnnByteVectorField vectorField = (KnnByteVectorField) fields.get(0);
        vectorField.vectorValue();
        assertArrayEquals(
            "Parsed vector is not equal to original.",
            new byte[] { (byte) -1, (byte) 1, (byte) 127 },
            vectorField.vectorValue()
        );
        assertEquals(
            similarity.vectorSimilarityFunction(IndexVersion.current(), ElementType.BYTE),
            vectorField.fieldType().vectorSimilarityFunction()
        );
    }

    public void testDotProductWithInvalidNorm() throws Exception {
        var base = new DenseVectorMappingBuilder().index(true).similarity(VectorSimilarity.DOT_PRODUCT);
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> base.clone().dims(3).build(b)));
        float[] vector = { -12.1f, 2.7f, -4 };
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", vector)))
        );
        assertNotNull(e.getCause());
        assertThat(
            e.getCause().getMessage(),
            containsString(
                "The [dot_product] similarity can only be used with unit-length vectors. Preview of invalid vector: [-12.1, 2.7, -4.0]"
            )
        );

        DocumentMapper mapperWithLargerDim = createDocumentMapper(fieldMapping(b -> base.clone().dims(6).build(b)));
        float[] largerVector = { -12.1f, 2.7f, -4, 1.05f, 10.0f, 29.9f };
        e = expectThrows(DocumentParsingException.class, () -> mapperWithLargerDim.parse(source(b -> b.array("field", largerVector))));
        assertNotNull(e.getCause());
        assertThat(
            e.getCause().getMessage(),
            containsString(
                "The [dot_product] similarity can only be used with unit-length vectors. "
                    + "Preview of invalid vector: [-12.1, 2.7, -4.0, 1.05, 10.0, ...]"
            )
        );
    }

    public void testCosineWithZeroVector() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(true).similarity(VectorSimilarity.COSINE).build(b))
        );
        float[] vector = { -0.0f, 0.0f, 0.0f };
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", vector)))
        );
        assertNotNull(e.getCause());
        assertThat(
            e.getCause().getMessage(),
            containsString(
                "The [cosine] similarity does not support vectors with zero magnitude. Preview of invalid vector: [-0.0, 0.0, 0.0]"
            )
        );
    }

    public void testCosineWithZeroByteVector() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(3)
                    .index(true)
                    .similarity(VectorSimilarity.COSINE)
                    .elementType(ElementType.BYTE)
                    .build(b)
            )
        );
        float[] vector = { -0.0f, 0.0f, 0.0f };
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", vector)))
        );
        assertNotNull(e.getCause());
        assertThat(
            e.getCause().getMessage(),
            containsString("The [cosine] similarity does not support vectors with zero magnitude. Preview of invalid vector: [0, 0, 0]")
        );
    }

    public void testMaxInnerProductWithValidNorm() throws Exception {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(true).similarity(VectorSimilarity.MAX_INNER_PRODUCT).build(b))
        );
        float[] vector = { -12.1f, 2.7f, -4 };
        // Shouldn't throw
        mapper.parse(source(b -> b.array("field", vector)));
    }

    public void testWithExtremeFloatVector() throws Exception {
        for (VectorSimilarity vs : List.of(VectorSimilarity.COSINE, VectorSimilarity.DOT_PRODUCT, VectorSimilarity.COSINE)) {
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(true).similarity(vs).build(b))
            );
            float[] vector = { 0.07247924f, -4.310546E-11f, -1.7255947E30f };
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.array("field", vector)))
            );
            assertNotNull(e.getCause());
            assertThat(
                e.getCause().getMessage(),
                containsString(
                    "NaN or Infinite magnitude detected, this usually means the vector values are too extreme to fit within a float."
                )
            );
        }
    }

    public void testInvalidParameters() {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(false).similarity(VectorSimilarity.L2_NORM).build(b))
            )
        );
        assertThat(
            e.getMessage(),
            containsString("Field [similarity] can only be specified for a field of type [dense_vector] when it is indexed")
        );

        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(3)
                        .index(false)
                        .indexOptions(Map.of("type", "hnsw", "m", 5, "ef_construction", 100))
                        .build(b)
                )
            )
        );
        assertThat(
            e.getMessage(),
            containsString("Field [index_options] can only be specified for a field of type [dense_vector] when it is indexed")
        );

        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(3)
                        .index(true)
                        .similarity(VectorSimilarity.L2_NORM)
                        .indexOptions(Map.of())
                        .build(b)
                )
            )
        );
        assertThat(e.getMessage(), containsString("[index_options] requires field [type] to be configured"));

        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).additionalParams(fb -> fb.field("element_type", "foo")).build(b))
            )
        );
        assertThat(e.getMessage(), containsString("invalid element_type [foo]; available types are "));
        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(3)
                        .index(true)
                        .similarity(VectorSimilarity.L2_NORM)
                        .indexOptions(Map.of("type", "hnsw", "foo", Map.of()))
                        .build(b)
                )
            )
        );
        assertThat(
            e.getMessage(),
            containsString("Failed to parse mapping: Mapping definition for [field] has unsupported parameters:  [foo : {}]")
        );
        List<String> floatOnlyQuantizations = new ArrayList<>(
            Arrays.asList("int4_hnsw", "int8_hnsw", "int8_flat", "int4_flat", "bbq_hnsw", "bbq_flat")
        );
        for (String quantizationKind : floatOnlyQuantizations) {
            e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().dims(64)
                            .index(true)
                            .similarity(VectorSimilarity.L2_NORM)
                            .elementType(ElementType.BYTE)
                            .indexOptions(Map.of("type", quantizationKind))
                            .build(b)
                    )
                )
            );
            assertThat(
                e.getMessage(),
                containsString("Failed to parse mapping: [element_type] cannot be [byte] when using index type [" + quantizationKind + "]")
            );
        }
    }

    public void testInvalidParametersBeforeIndexedByDefault() {
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION,
                fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(true).build(b))
            )
        );

        assertThat(e.getMessage(), containsString("Field [index] requires field [similarity] to be configured and not null"));

        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION,
                fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).similarity(VectorSimilarity.COSINE).build(b))
            )
        );

        assertThat(
            e.getMessage(),
            containsString("Field [similarity] can only be specified for a field of type [dense_vector] when it is indexed")
        );

        e = expectThrows(
            MapperParsingException.class,
            () -> createDocumentMapper(
                INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION,
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(3)
                        .indexOptions(Map.of("type", "hnsw", "m", 200, "ef_construction", 20))
                        .build(b)
                )
            )
        );

        assertThat(
            e.getMessage(),
            containsString("Field [index_options] can only be specified for a field of type [dense_vector] when it is indexed")
        );
    }

    public void testDefaultParamsBeforeIndexByDefault() throws Exception {
        DocumentMapper documentMapper = createDocumentMapper(
            INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION,
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).build(b))
        );
        DenseVectorFieldMapper denseVectorFieldMapper = (DenseVectorFieldMapper) documentMapper.mappers().getMapper("field");
        DenseVectorFieldType denseVectorFieldType = denseVectorFieldMapper.fieldType();

        assertTrue(denseVectorFieldType.indexType().hasOnlyDocValues());
        assertNull(denseVectorFieldType.getSimilarity());
    }

    public void testParamsBeforeIndexByDefault() throws Exception {
        DocumentMapper documentMapper = createDocumentMapper(
            INDEXED_BY_DEFAULT_PREVIOUS_INDEX_VERSION,
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).index(true).similarity(VectorSimilarity.DOT_PRODUCT).build(b))
        );
        DenseVectorFieldMapper denseVectorFieldMapper = (DenseVectorFieldMapper) documentMapper.mappers().getMapper("field");
        DenseVectorFieldType denseVectorFieldType = denseVectorFieldMapper.fieldType();

        assertTrue(denseVectorFieldType.indexType().hasVectors());
        assertEquals(VectorSimilarity.DOT_PRODUCT, denseVectorFieldType.getSimilarity());
    }

    public void testDefaultParamsIndexByDefault() throws Exception {
        DocumentMapper documentMapper = createDocumentMapper(fieldMapping(b -> new DenseVectorMappingBuilder().dims(3).build(b)));
        DenseVectorFieldMapper denseVectorFieldMapper = (DenseVectorFieldMapper) documentMapper.mappers().getMapper("field");
        DenseVectorFieldType denseVectorFieldType = denseVectorFieldMapper.fieldType();

        assertTrue(denseVectorFieldType.indexType().hasVectors());
        assertEquals(VectorSimilarity.COSINE, denseVectorFieldType.getSimilarity());
    }

    public void testDefaultIndexOptions() throws IOException {
        for (int i = 0; i < 100; i++) {
            // Pick a random index version from one of three eras that each produce different default index options
            int era = randomIntBetween(0, 3);
            IndexVersion indexVersion = switch (era) {
                case 0 -> IndexVersionUtils.randomVersionBetween(
                    IndexVersionUtils.getLowestReadCompatibleVersion(),
                    IndexVersionUtils.getPreviousVersion(DenseVectorFieldMapper.DEFAULT_TO_INT8)
                );
                case 1 -> IndexVersionUtils.randomVersionBetween(
                    DenseVectorFieldMapper.DEFAULT_TO_INT8,
                    IndexVersionUtils.getPreviousVersion(DenseVectorFieldMapper.DEFAULT_TO_BBQ)
                );
                case 2 -> IndexVersionUtils.randomVersionBetween(
                    DenseVectorFieldMapper.DEFAULT_TO_BBQ,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.DENSE_VECTOR_BFLOAT16_DEFAULT_INDEX_OPTIONS)
                );
                case 3 -> IndexVersionUtils.randomVersionBetween(
                    IndexVersions.DENSE_VECTOR_BFLOAT16_DEFAULT_INDEX_OPTIONS,
                    IndexVersion.current()
                );
                default -> throw new AssertionError("Unexpected value: " + era);
            };

            boolean defaultInt8Hnsw = indexVersion.onOrAfter(DenseVectorFieldMapper.DEFAULT_TO_INT8);
            boolean defaultBBQHnsw = indexVersion.onOrAfter(DenseVectorFieldMapper.DEFAULT_TO_BBQ);

            final ElementType elementType = randomFrom(ElementType.values());
            final int dims = DenseVectorFieldMapperTestUtils.randomCompatibleDimensions(elementType, 512);
            final VectorSimilarity similarity = randomFrom(
                DenseVectorFieldMapperTestUtils.getSupportedSimilarities(elementType)
                    .stream()
                    .map(SimilarityMeasure::vectorSimilarity)
                    .toList()
            );

            MapperService mapperService = createMapperService(
                indexVersion,
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(dims).index(true).similarity(similarity).elementType(elementType).build(b)
                )
            );

            DenseVectorFieldMapper mapper = (DenseVectorFieldMapper) mapperService.mappingLookup().getMapper("field");
            DenseVectorFieldMapper.DenseVectorIndexOptions indexOptions = mapper.fieldType().getIndexOptions();

            if (DenseVectorFieldMapperTestUtils.elementTypesWithDefaultIndexOptions(indexVersion).contains(elementType) == false) {
                assertNull(indexOptions);
            } else if (defaultBBQHnsw && dims >= DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD) {
                assertThat(indexOptions, instanceOf(DenseVectorFieldMapper.BBQHnswIndexOptions.class));
            } else if (defaultInt8Hnsw) {
                // INT8 era, or BBQ era with dims below the BBQ threshold
                assertThat(indexOptions, instanceOf(DenseVectorFieldMapper.Int8HnswIndexOptions.class));
            } else {
                assertNull(indexOptions);
            }
        }
    }

    public void testValidateOnBuild() {
        final MapperBuilderContext context = MapperBuilderContext.root(false, false);

        int dimensions = randomIntBetween(64, 1024);
        // Build a dense vector field mapper with float element type, which will trigger int8 HNSW index options
        DenseVectorFieldMapper mapper = new DenseVectorFieldMapper.Builder(
            "test",
            IndexVersion.current(),
            IndexMode.STANDARD,
            false,
            false,
            List.of(),
            false
        ).elementType(ElementType.FLOAT).dimensions(dimensions).build(context);

        // Change the element type to byte, which is incompatible with the int8 HNSW index options the field was built with
        DenseVectorFieldMapper.Builder builder = new DenseVectorFieldMapper.Builder(
            "test",
            IndexVersion.current(),
            IndexMode.STANDARD,
            false,
            false,
            List.of(),
            false
        ).elementType(ElementType.BYTE).dimensions(dimensions).indexOptions(mapper.fieldType().getIndexOptions());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.build(context));
        assertThat(
            e.getMessage(),
            containsString(
                dimensions >= DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD
                    ? "[element_type] cannot be [byte] when using index type [bbq_hnsw]"
                    : "[element_type] cannot be [byte] when using index type [int8_hnsw]"
            )
        );
    }

    private static float[] decodeDenseVector(IndexVersion indexVersion, BytesRef encodedVector) {
        int dimCount = VectorEncoderDecoder.denseVectorLength(indexVersion, encodedVector);
        float[] vector = new float[dimCount];
        VectorEncoderDecoder.decodeDenseVector(indexVersion, encodedVector, vector);
        return vector;
    }

    public void testDocumentsWithIncorrectDims() throws Exception {
        for (boolean index : Arrays.asList(false, true)) {
            int dims = 3;
            var mapping = new DenseVectorMappingBuilder().dims(dims).index(index);
            if (index) {
                mapping.similarity(VectorSimilarity.DOT_PRODUCT);
            }
            XContentBuilder fieldMapping = fieldMapping(mapping::build);

            DocumentMapper mapper = createDocumentMapper(fieldMapping);

            // test that error is thrown when a document has number of dims more than defined in the mapping
            float[] invalidVector = new float[dims + 1];
            DocumentParsingException e = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.array("field", invalidVector)))
            );
            assertThat(e.getCause().getMessage(), containsString("has more dimensions than defined in the mapping [3]"));

            // test that error is thrown when a document has number of dims less than defined in the mapping
            float[] invalidVector2 = new float[dims - 1];
            DocumentParsingException e2 = expectThrows(
                DocumentParsingException.class,
                () -> mapper.parse(source(b -> b.array("field", invalidVector2)))
            );
            assertThat(
                e2.getCause().getMessage(),
                containsString("has a different number of dimensions [2] than defined in the mapping [3]")
            );
        }
    }

    private record InvalidEncodedVector(String encoded, String expectedMessage) {}

    private static List<InvalidEncodedVector> invalidEncodedVectors(ElementType elementType, int dims) {
        return switch (elementType) {
            case BYTE, BIT -> List.of(
                // Not valid base64 and not valid hex
                new InvalidEncodedVector("garbage!", "value must be a valid base64 or hex string"),
                // Valid hex of wrong length; also valid base64 but wrong length — hex message wins
                new InvalidEncodedVector(
                    "807f0a0b",
                    "hex-decoded vector has a different number of dimensions [" + elementType.dims(4) + "] than the expected [" + dims + "]"
                ),
                // Valid base64 of wrong byte count; leading '/' is not a hex digit so not misread as hex
                new InvalidEncodedVector(
                    "/wAAAA==",
                    "Base64 decoded vector byte length [4] does not match the expected length of ["
                        + elementType.vectorLength(dims)
                        + "] for dimension count ["
                        + dims
                        + "]"
                )
            );
            case FLOAT, BFLOAT16 -> List.of(
                // Not valid base64; hex is disabled for float fields
                new InvalidEncodedVector("not-valid-base64!!!", "value must be a valid base64 string"),
                // '807f0a' is hex-looking but hex is disabled; Java decodes it as base64 to 4 bytes (not 12 or 6)
                new InvalidEncodedVector(
                    "807f0a",
                    "Base64 decoded vector byte length [4] does not match the expected length of [12] or [6] for dimension count ["
                        + dims
                        + "]"
                ),
                // Valid base64 of 8 bytes; accepted lengths are 12 (float32) or 6 (bfloat16)
                new InvalidEncodedVector(
                    "PczMzT5MzM0=",
                    "Base64 decoded vector byte length [8] does not match the expected length of [12] or [6] for dimension count ["
                        + dims
                        + "]"
                )
            );
        };
    }

    public void testDocumentsWithInvalidEncodedVectors() throws Exception {
        for (ElementType elementType : List.of(ElementType.BYTE, ElementType.BIT, ElementType.FLOAT, ElementType.BFLOAT16)) {
            int dims = elementType.dims(3);
            DocumentMapper mapper = createDocumentMapper(
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(dims)
                        .index(true)
                        .similarity(VectorSimilarity.L2_NORM)
                        .elementType(elementType)
                        .build(b)
                )
            );
            for (InvalidEncodedVector invalid : invalidEncodedVectors(elementType, dims)) {
                DocumentParsingException e = expectThrows(
                    DocumentParsingException.class,
                    () -> mapper.parse(source(b -> b.field("field", invalid.encoded())))
                );
                assertThat(e.getCause().getMessage(), containsString(invalid.expectedMessage()));
            }
        }
    }

    public void testCosineDenseVectorValues() throws IOException {
        final int dims = randomIntBetween(64, 2048);
        VectorSimilarity similarity = VectorSimilarity.COSINE;
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(dims).index(true).similarity(similarity).build(b))
        );
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat() * randomIntBetween(1, 10);
        }
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));
        List<IndexableField> fields = doc1.rootDoc().getFields("field");

        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnFloatVectorField.class));
        KnnFloatVectorField vectorField = (KnnFloatVectorField) fields.get(0);
        // Cosine vectors are now normalized
        VectorUtil.l2normalize(vector);
        assertArrayEquals("Parsed vector is not equal to normalized original.", vector, vectorField.vectorValue(), 0.001f);
    }

    public void testCosineDenseVectorValuesOlderIndexVersions() throws IOException {
        final int dims = randomIntBetween(64, 2048);
        VectorSimilarity similarity = VectorSimilarity.COSINE;
        DocumentMapper mapper = createDocumentMapper(
            IndexVersionUtils.randomVersionBetween(IndexVersions.V_8_0_0, IndexVersions.NEW_SPARSE_VECTOR),
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(dims).index(true).similarity(similarity).build(b))
        );
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat() * randomIntBetween(1, 10);
        }
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));
        List<IndexableField> fields = doc1.rootDoc().getFields("field");

        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnFloatVectorField.class));
        KnnFloatVectorField vectorField = (KnnFloatVectorField) fields.get(0);
        // Cosine vectors are now normalized
        assertArrayEquals("Parsed vector is not equal to original.", vector, vectorField.vectorValue(), 0.001f);
    }

    /**
     * Test that max dimensions limit for float dense_vector field
     * is 4096 as defined by {@link DenseVectorFieldMapper#MAX_DIMS_COUNT}
     */
    public void testMaxDimsFloatVector() throws IOException {
        final int dims = 4096;
        VectorSimilarity similarity = VectorSimilarity.COSINE;
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> new DenseVectorMappingBuilder().dims(dims).index(true).similarity(similarity).build(b))
        );

        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat();
        }
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));
        List<IndexableField> fields = doc1.rootDoc().getFields("field");

        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnFloatVectorField.class));
        KnnFloatVectorField vectorField = (KnnFloatVectorField) fields.get(0);
        assertEquals(dims, vectorField.fieldType().vectorDimension());
        assertEquals(VectorEncoding.FLOAT32, vectorField.fieldType().vectorEncoding());
        assertEquals(VectorSimilarityFunction.DOT_PRODUCT, vectorField.fieldType().vectorSimilarityFunction());
        // Cosine vectors are now normalized
        VectorUtil.l2normalize(vector);
        assertArrayEquals("Parsed vector is not equal to original.", vector, vectorField.vectorValue(), 0.001f);
    }

    /**
     * Test that max dimensions limit for byte dense_vector field
     * is 4096 as defined by {@link KnnByteVectorField}
     */
    public void testMaxDimsByteVector() throws IOException {
        final int dims = 4096;
        VectorSimilarity similarity = VectorSimilarity.COSINE;
        ;
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims).index(true).similarity(similarity).elementType(ElementType.BYTE).build(b)
            )
        );

        byte[] vector = new byte[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomByte();
        }
        ParsedDocument doc1 = mapper.parse(source(b -> b.array("field", vector)));
        List<IndexableField> fields = doc1.rootDoc().getFields("field");

        assertEquals(1, fields.size());
        assertThat(fields.get(0), instanceOf(KnnByteVectorField.class));
        KnnByteVectorField vectorField = (KnnByteVectorField) fields.get(0);
        assertEquals(dims, vectorField.fieldType().vectorDimension());
        assertEquals(VectorEncoding.BYTE, vectorField.fieldType().vectorEncoding());
        assertEquals(
            similarity.vectorSimilarityFunction(IndexVersion.current(), ElementType.BYTE),
            vectorField.fieldType().vectorSimilarityFunction()
        );
        assertArrayEquals("Parsed vector is not equal to original.", vector, vectorField.vectorValue());
    }

    public void testVectorSimilarity() {
        assertEquals(
            VectorSimilarityFunction.COSINE,
            VectorSimilarity.COSINE.vectorSimilarityFunction(IndexVersion.current(), ElementType.BYTE)
        );
        assertEquals(
            VectorSimilarityFunction.COSINE,
            VectorSimilarity.COSINE.vectorSimilarityFunction(
                IndexVersionUtils.randomVersionBetween(
                    IndexVersions.V_8_0_0,
                    IndexVersionUtils.getPreviousVersion(DenseVectorFieldMapper.NORMALIZE_COSINE)
                ),
                ElementType.FLOAT
            )
        );
        assertEquals(
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarity.COSINE.vectorSimilarityFunction(
                IndexVersionUtils.randomVersionBetween(DenseVectorFieldMapper.NORMALIZE_COSINE, IndexVersion.current()),
                ElementType.FLOAT
            )
        );
        // the default similarity function is raw scoring: never apply the NORMALIZE_COSINE optimization
        assertEquals(VectorSimilarityFunction.COSINE, VectorSimilarity.COSINE.defaultVectorSimilarityFunction());
        assertEquals(
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarity.L2_NORM.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.BYTE)
        );
        assertEquals(
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarity.L2_NORM.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.FLOAT)
        );
        assertEquals(VectorSimilarityFunction.EUCLIDEAN, VectorSimilarity.L2_NORM.defaultVectorSimilarityFunction());
        assertEquals(
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarity.DOT_PRODUCT.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.BYTE)
        );
        assertEquals(
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarity.DOT_PRODUCT.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.FLOAT)
        );
        assertEquals(VectorSimilarityFunction.DOT_PRODUCT, VectorSimilarity.DOT_PRODUCT.defaultVectorSimilarityFunction());
        assertEquals(
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT,
            VectorSimilarity.MAX_INNER_PRODUCT.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.BYTE)
        );
        assertEquals(
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT,
            VectorSimilarity.MAX_INNER_PRODUCT.vectorSimilarityFunction(IndexVersionUtils.randomVersion(), ElementType.FLOAT)
        );
        assertEquals(VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT, VectorSimilarity.MAX_INNER_PRODUCT.defaultVectorSimilarityFunction());
    }

    @Override
    protected void assertFetchMany(MapperService mapperService, String field, Object value, String format, int count) throws IOException {
        assumeFalse("Dense vectors currently don't support multiple values in the same field", false);
    }

    /**
     * Dense vectors don't support doc values or string representation (for doc value parser/fetching).
     * We may eventually support that, but until then, we only verify that the parsing and fields fetching matches the provided value object
     */
    @Override
    protected void assertFetch(MapperService mapperService, String field, Object value, String format) throws IOException {
        MappedFieldType ft = mapperService.fieldType(field);
        MappedFieldType.FielddataOperation fdt = MappedFieldType.FielddataOperation.SEARCH;
        SourceToParse source = source(b -> b.field(ft.name(), value));
        SearchExecutionContext searchExecutionContext = mock(SearchExecutionContext.class);
        when(searchExecutionContext.getIndexSettings()).thenReturn(mapperService.getIndexSettings());
        when(searchExecutionContext.isSourceEnabled()).thenReturn(true);
        when(searchExecutionContext.sourcePath(field)).thenReturn(Set.of(field));
        when(searchExecutionContext.getForField(ft, fdt)).thenAnswer(inv -> fieldDataLookup(mapperService).apply(ft, () -> {
            throw new UnsupportedOperationException();
        }, fdt));
        ValueFetcher nativeFetcher = ft.valueFetcher(searchExecutionContext, format);
        ParsedDocument doc = mapperService.documentMapper().parse(source);
        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), ir -> {
            Source s = SourceProvider.fromLookup(
                mapperService.mappingLookup(),
                null,
                mapperService.getMapperMetrics().sourceFieldMetrics(),
                null
            ).getSource(ir.leaves().get(0), 0);
            nativeFetcher.setNextReader(ir.leaves().get(0));
            List<Object> fromNative = nativeFetcher.fetchValues(s, 0, new ArrayList<>());
            DenseVectorFieldType denseVectorFieldType = (DenseVectorFieldType) ft;
            switch (denseVectorFieldType.getElementType()) {
                case BYTE -> {
                    assumeFalse("byte element type testing not currently added", false);
                }
                case FLOAT -> {
                    float[] fetchedFloats = new float[denseVectorFieldType.getVectorDimensions()];
                    int i = 0;
                    for (var f : fromNative) {
                        assert f instanceof Number;
                        fetchedFloats[i++] = ((Number) f).floatValue();
                    }
                    assertThat("fetching " + value, fetchedFloats, equalTo(value));
                }
            }
        });
    }

    @Override
    // TODO: add `byte` element_type tests
    protected void randomFetchTestFieldConfig(XContentBuilder b) throws IOException {
        boolean index = randomBoolean();
        var mapping = new DenseVectorMappingBuilder().dims(randomIntBetween(2, 4096)).elementType(ElementType.FLOAT);
        if (index) {
            mapping.index(true).similarity(randomFrom(VectorSimilarity.values()));
        }
        mapping.build(b);
    }

    @Override
    protected Object generateRandomInputValue(MappedFieldType ft) {
        DenseVectorFieldType vectorFieldType = (DenseVectorFieldType) ft;
        return switch (vectorFieldType.getElementType()) {
            case BYTE -> randomByteArrayOfLength(vectorFieldType.getVectorDimensions());
            case FLOAT, BFLOAT16 -> randomNormalizedVector(vectorFieldType.getVectorDimensions());
            case BIT -> randomByteArrayOfLength(vectorFieldType.getVectorDimensions() / 8);
        };
    }

    public void testCannotBeUsedInMultifields() {
        Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(fieldMapping(b -> {
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("vectors");
            minimalMapping(b);
            b.endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("Field [vectors] of type [dense_vector] can't be used in multifields"));
    }

    public void testByteVectorIndexBoundaries() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(3)
                    .index(true)
                    .similarity(VectorSimilarity.COSINE)
                    .elementType(ElementType.BYTE)
                    .build(b)
            )
        );

        Exception e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", new float[] { 128, 0, 0 })))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("element_type [byte] vectors only support integers between [-128, 127] but found [128] at dim [0];")
        );

        e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.array("field", new float[] { 18.2f, 0, 0 }))));
        assertThat(
            e.getCause().getMessage(),
            containsString("element_type [byte] vectors only support non-decimal values but found decimal value [18.2] at dim [0];")
        );

        e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", new float[] { 0.0f, 0.0f, -129.0f })))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("element_type [byte] vectors only support integers between [-128, 127] but found [-129] at dim [2];")
        );
    }

    public void testByteVectorQueryBoundaries() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(3)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .elementType(ElementType.BYTE)
                    .indexOptions(Map.of("type", "hnsw", "m", 3, "ef_construction", 10))
                    .build(b)
            )
        );

        DenseVectorFieldType denseVectorFieldType = (DenseVectorFieldType) mapperService.fieldType("field");

        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 128, 0, 0 }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors only support integers between [-128, 127] but found [128.0] at dim [0];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 0.0f, 0f, -129.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors only support integers between [-128, 127] but found [-129.0] at dim [2];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 0.0f, 0.5f, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors only support non-decimal values but found decimal value [0.5] at dim [1];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 0, 0.0f, -0.25f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors only support non-decimal values but found decimal value [-0.25] at dim [2];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { Float.NaN, 0f, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("element_type [byte] vectors do not support NaN values but found [NaN] at dim [0];"));

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { Float.POSITIVE_INFINITY, 0f, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors do not support infinite values but found [Infinity] at dim [0];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 0, Float.NEGATIVE_INFINITY, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [byte] vectors do not support infinite values but found [-Infinity] at dim [1];")
        );
    }

    public void testFloatVectorQueryBoundaries() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(3)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .elementType(ElementType.FLOAT)
                    .indexOptions(Map.of("type", "hnsw", "m", 3, "ef_construction", 10))
                    .build(b)
            )
        );

        DenseVectorFieldType denseVectorFieldType = (DenseVectorFieldType) mapperService.fieldType("field");

        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { Float.NaN, 0f, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("element_type [float] vectors do not support NaN values but found [NaN] at dim [0];"));

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { Float.POSITIVE_INFINITY, 0f, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [float] vectors do not support infinite values but found [Infinity] at dim [0];")
        );

        e = expectThrows(
            IllegalArgumentException.class,
            () -> denseVectorFieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 0, Float.NEGATIVE_INFINITY, 0.0f }),
                3,
                3,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(
            e.getMessage(),
            containsString("element_type [float] vectors do not support infinite values but found [-Infinity] at dim [1];")
        );
    }

    public void testKnnVectorsFormat() throws IOException {
        final int m = randomIntBetween(1, DEFAULT_MAX_CONN + 10);
        final int efConstruction = randomIntBetween(1, DEFAULT_BEAM_WIDTH + 10);
        boolean setM = randomBoolean();
        boolean setEfConstruction = randomBoolean();
        Map<String, Object> indexOptions = new HashMap<>();
        indexOptions.put("type", "hnsw");
        if (setM) {
            indexOptions.put("m", m);
        }
        if (setEfConstruction) {
            indexOptions.put("ef_construction", efConstruction);
        }
        MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_4_0),
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(indexOptions)
                    .build(b)
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");

        assertThat(
            knnVectorsFormat,
            hasToString(
                allOf(
                    startsWith(
                        "ES93HnswVectorsFormat(name=ES93HnswVectorsFormat, maxConn="
                            + (setM ? m : DEFAULT_MAX_CONN)
                            + ", beamWidth="
                            + (setEfConstruction ? efConstruction : DEFAULT_BEAM_WIDTH)
                            + ", hnswGraphThreshold="
                            + ES93HnswVectorsFormat.HNSW_GRAPH_THRESHOLD
                            + ", flatVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat"
                    ),
                    anyOf(
                        containsString(
                            "flatVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=PanamaFlatVectorScorer())), useDirectIO=false, onDiskMerge=false)"
                        ),
                        containsString(
                            "flatVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=ESDefaultFlatVectorScorer(delegate="
                                + "Lucene99MemorySegmentFlatVectorsScorer()))), useDirectIO=false, onDiskMerge=false)"
                        )
                    )
                )
            )
        );
    }

    public void testDefaultHnswParamsForBitWithoutIndexOptions() throws IOException {
        assertHnswParams(ElementType.BIT, null, "ES93HnswVectorsFormat", DEFAULT_MAX_CONN, DEFAULT_BEAM_WIDTH);
    }

    public void testDefaultHnswParamsForByteWithoutIndexOptions() throws IOException {
        assertHnswParams(ElementType.BYTE, null, "ES93HnswVectorsFormat", DEFAULT_MAX_CONN, DEFAULT_BEAM_WIDTH);
    }

    public void testDefaultHnswParamsForSmallFloatWithoutIndexOptions() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        int dims = randomIntBetween(1, DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD - 1);
        assertHnswParams(elementType, dims, null, "ES94HnswScalarQuantizedVectorsFormat", DEFAULT_MAX_CONN, DEFAULT_BEAM_WIDTH);
    }

    public void testDefaultHnswParamsForLargeFloatWithoutIndexOptions() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        int dims = randomIntBetween(DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD, 2048);
        assertHnswParams(elementType, dims, null, "ES93HnswBinaryQuantizedVectorsFormat", DEFAULT_MAX_CONN, DEFAULT_BEAM_WIDTH);
    }

    public void testDefaultHnswParamsForHnswTypeWithoutParams() throws IOException {
        ElementType elementType = randomFrom(ElementType.BIT, ElementType.BYTE, ElementType.FLOAT, ElementType.BFLOAT16);
        assertRandomlyOmittedHnswParams(elementType, "hnsw", "ES93HnswVectorsFormat");
    }

    public void testDefaultHnswParamsForInt8HnswTypeWithoutParams() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        assertRandomlyOmittedHnswParams(elementType, "int8_hnsw", "ES94HnswScalarQuantizedVectorsFormat");
    }

    public void testDefaultHnswParamsForInt4HnswTypeWithoutParams() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        assertRandomlyOmittedHnswParams(elementType, "int4_hnsw", "ES94HnswScalarQuantizedVectorsFormat");
    }

    public void testDefaultHnswParamsForBbqHnswTypeWithoutParams() throws IOException {
        ElementType elementType = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        assertRandomlyOmittedHnswParams(elementType, "bbq_hnsw", "ES93HnswBinaryQuantizedVectorsFormat");
    }

    private void assertRandomlyOmittedHnswParams(ElementType elementType, String type, String expectedFormatName) throws IOException {
        int m = randomIntBetween(2, DEFAULT_MAX_CONN + 10);
        int efConstruction = randomIntBetween(1, DEFAULT_BEAM_WIDTH + 10);
        boolean setM = randomBoolean();
        boolean setEfConstruction = randomBoolean();
        Map<String, Object> indexOptions = new HashMap<>();
        indexOptions.put("type", type);
        if (setM) {
            indexOptions.put("m", m);
        }
        if (setEfConstruction) {
            indexOptions.put("ef_construction", efConstruction);
        }
        int dims = DenseVectorFieldMapperTestUtils.randomCompatibleDimensions(elementType, 64, 512);
        if (type.equals("int4_hnsw")) {
            dims = dims % 2 == 0 ? dims : dims + 1;
        }
        assertHnswParams(
            elementType,
            dims,
            indexOptions,
            expectedFormatName,
            setM ? m : DEFAULT_MAX_CONN,
            setEfConstruction ? efConstruction : DEFAULT_BEAM_WIDTH
        );
    }

    private void assertHnswParams(
        ElementType elementType,
        Map<String, Object> indexOptions,
        String expectedFormatName,
        int expectedMaxConn,
        int expectedBeamWidth
    ) throws IOException {
        assertHnswParams(
            elementType,
            DenseVectorFieldMapperTestUtils.randomCompatibleDimensions(elementType, 64, 512),
            indexOptions,
            expectedFormatName,
            expectedMaxConn,
            expectedBeamWidth
        );
    }

    private void assertHnswParams(
        ElementType elementType,
        int dims,
        Map<String, Object> indexOptions,
        String expectedFormatName,
        int expectedMaxConn,
        int expectedBeamWidth
    ) throws IOException {
        SimilarityMeasure similarity = randomFrom(DenseVectorFieldMapperTestUtils.getSupportedSimilarities(elementType));
        MapperService mapperService = createMapperService(
            IndexVersion.current(),
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims)
                    .elementType(elementType)
                    .index(true)
                    .similarity(similarity.vectorSimilarity())
                    .indexOptions(indexOptions)
                    .build(b)
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
        DenseVectorFieldType fieldType = (DenseVectorFieldType) mapperService.fieldType("field");

        assertThat(
            "element type ["
                + elementType
                + "], dims ["
                + dims
                + "], similarity ["
                + similarity
                + "], index options ["
                + indexOptions
                + "]",
            knnVectorsFormat,
            hasToString(
                startsWith(
                    expectedHnswFormatPrefix(
                        elementType,
                        fieldType.getIndexOptions() == null ? null : fieldType.getIndexOptions().getType(),
                        expectedFormatName,
                        expectedMaxConn,
                        expectedBeamWidth
                    )
                )
            )
        );
    }

    /**
     * The expected start of the {@code toString()} of the HNSW format chosen for a field with the given element type and
     * resolved index type, given the format name and HNSW parameters the default (CPU) formats would use. Subclasses that
     * plug in different formats, such as the GPU plugin's, override this to translate the expectation.
     * {@code indexType} is {@code null} when the field resolves no index options, as for bit and byte fields without them.
     */
    protected String expectedHnswFormatPrefix(
        ElementType elementType,
        DenseVectorFieldMapper.VectorIndexType indexType,
        String formatName,
        int maxConn,
        int beamWidth
    ) {
        return formatName + "(name=" + formatName + ", maxConn=" + maxConn + ", beamWidth=" + beamWidth + ",";
    }

    public void testConfidenceIntervalDeprecationOnLatestIndexVersion() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            IndexVersions.UPGRADE_TO_LUCENE_10_4_0,
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(6)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(Map.of("type", "int8_hnsw", "confidence_interval", 0.95f))
                    .build(b)
            )
        );
        assertTrue(mapper.mappingSource().string().contains("\"confidence_interval\":0.95"));
        assertWarnings(
            "Parameter [confidence_interval] in [index_options] for dense_vector field "
                + "[field] is deprecated and will be removed in a future version"
        );
    }

    public void testConfidenceIntervalNoDeprecationBeforeLatestIndexVersion() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_4_0),
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(6)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(Map.of("type", "int8_hnsw", "confidence_interval", 0.95f))
                    .build(b)
            )
        );
        assertTrue(mapper.mappingSource().string().contains("\"confidence_interval\":0.95"));
        assertWarnings();
    }

    public void testKnnQuantizedFlatVectorsFormat() throws IOException {
        for (String quantizedFlatFormat : new String[] { "int8_flat", "int4_flat" }) {
            MapperService mapperService = createMapperService(
                IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_4_0),
                fieldMapping(
                    b -> new DenseVectorMappingBuilder().dims(dims)
                        .index(true)
                        .similarity(VectorSimilarity.DOT_PRODUCT)
                        .indexOptions(Map.of("type", quantizedFlatFormat))
                        .build(b)
                )
            );
            CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
            Codec codec = codecService.codec("default");
            assertThat(codec, instanceOf(PerFieldMapperCodec.class));
            KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
            VectorScorerFactory factory = ESVectorizationProvider.getInstance().getVectorScorerFactory();
            String encoding = quantizedFlatFormat.equals("int4_flat") ? "PACKED_NIBBLE" : "SEVEN_BIT";
            assertThat(
                knnVectorsFormat,
                hasToString(
                    allOf(
                        containsString("ES94ScalarQuantizedVectorsFormat(name=ES94ScalarQuantizedVectorsFormat"),
                        containsString("encoding=" + encoding),
                        containsString("flatVectorScorer=ESQuantizedFlatVectorsScorer("),
                        containsString("factory=" + factory),
                        anyOf(
                            containsString(
                                "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                    + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                    + "ES93GenericFlatVectorScorer(delegate=PanamaFlatVectorScorer()))"
                                    + ", useDirectIO=false, onDiskMerge=false)"
                            ),
                            containsString(
                                "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                    + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                    + "ES93GenericFlatVectorScorer(delegate=ESDefaultFlatVectorScorer(delegate="
                                    + "Lucene99MemorySegmentFlatVectorsScorer()))), useDirectIO=false, onDiskMerge=false)"
                            )
                        )
                    )
                )
            );
        }
    }

    public void testKnnQuantizedHNSWVectorsFormat() throws IOException {
        final int m = randomIntBetween(1, DEFAULT_MAX_CONN + 10);
        final int efConstruction = randomIntBetween(1, DEFAULT_BEAM_WIDTH + 10);
        MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_4_0),
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(Map.of("type", "int8_hnsw", "m", m, "ef_construction", efConstruction))
                    .build(b)
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
        VectorScorerFactory factory = ESVectorizationProvider.getInstance().getVectorScorerFactory();
        assertThat(
            knnVectorsFormat,
            hasToString(
                allOf(
                    startsWith(
                        "ES94HnswScalarQuantizedVectorsFormat(name=ES94HnswScalarQuantizedVectorsFormat, maxConn="
                            + m
                            + ", beamWidth="
                            + efConstruction
                            + ", hnswGraphThreshold="
                            + ES93HnswVectorsFormat.HNSW_GRAPH_THRESHOLD
                            + ", flatVectorFormat=ES94ScalarQuantizedVectorsFormat(name=ES94ScalarQuantizedVectorsFormat"
                    ),
                    containsString("encoding=SEVEN_BIT"),
                    containsString("factory=" + factory),
                    anyOf(
                        containsString(
                            "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=PanamaFlatVectorScorer())), useDirectIO=false, onDiskMerge=false)"
                        ),
                        containsString(
                            "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=ESDefaultFlatVectorScorer(delegate="
                                + "Lucene99MemorySegmentFlatVectorsScorer()))), useDirectIO=false, onDiskMerge=false)"
                        )
                    )
                )
            )
        );
    }

    public void testKnnBBQHNSWVectorsFormat() throws IOException {
        final int m = randomIntBetween(1, DEFAULT_MAX_CONN + 10);
        final int efConstruction = randomIntBetween(1, DEFAULT_BEAM_WIDTH + 10);
        final int dims = randomIntBetween(64, 4096);
        MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_4_0),
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(Map.of("type", "bbq_hnsw", "m", m, "ef_construction", efConstruction))
                    .build(b)
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
        String expectedPrefix = "ES93HnswBinaryQuantizedVectorsFormat(name=ES93HnswBinaryQuantizedVectorsFormat, maxConn="
            + m
            + ", beamWidth="
            + efConstruction
            + ", hnswGraphThreshold="
            + ES93HnswBinaryQuantizedVectorsFormat.BBQ_HNSW_GRAPH_THRESHOLD
            + ", flatVectorFormat=ES93BinaryQuantizedVectorsFormat("
            + "name=ES93BinaryQuantizedVectorsFormat, "
            + "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat,"
            + " format=Lucene99FlatVectorsFormat";
        assertThat(knnVectorsFormat, hasToString(startsWith(expectedPrefix)));
    }

    public void testInvalidVectorDimensionsBBQ() {
        for (String quantizedFlatFormat : new String[] { "bbq_hnsw", "bbq_flat" }) {
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().dims(randomIntBetween(1, 63))
                            .index(true)
                            .similarity(VectorSimilarity.DOT_PRODUCT)
                            .elementType(ElementType.FLOAT)
                            .indexOptions(Map.of("type", quantizedFlatFormat))
                            .build(b)
                    )
                )
            );
            assertThat(e.getMessage(), containsString("does not support dimensions fewer than 64"));
        }
    }

    public void testKnnHalfByteQuantizedHNSWVectorsFormat() throws IOException {
        final int m = randomIntBetween(1, DEFAULT_MAX_CONN + 10);
        final int efConstruction = randomIntBetween(1, DEFAULT_BEAM_WIDTH + 10);
        MapperService mapperService = createMapperService(
            fieldMapping(
                b -> new DenseVectorMappingBuilder().dims(dims)
                    .index(true)
                    .similarity(VectorSimilarity.DOT_PRODUCT)
                    .indexOptions(Map.of("type", "int4_hnsw", "m", m, "ef_construction", efConstruction))
                    .build(b)
            )
        );
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        KnnVectorsFormat knnVectorsFormat = ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
        VectorScorerFactory factory = ESVectorizationProvider.getInstance().getVectorScorerFactory();
        assertThat(
            knnVectorsFormat,
            hasToString(
                allOf(
                    startsWith(
                        "ES94HnswScalarQuantizedVectorsFormat(name=ES94HnswScalarQuantizedVectorsFormat, maxConn="
                            + m
                            + ", beamWidth="
                            + efConstruction
                            + ", hnswGraphThreshold="
                            + ES93HnswVectorsFormat.HNSW_GRAPH_THRESHOLD
                            + ", flatVectorFormat=ES94ScalarQuantizedVectorsFormat(name=ES94ScalarQuantizedVectorsFormat"
                    ),
                    containsString("encoding=PACKED_NIBBLE"),
                    containsString("factory=" + factory),
                    anyOf(
                        containsString(
                            "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=PanamaFlatVectorScorer())), useDirectIO=false, onDiskMerge=false)"
                        ),
                        containsString(
                            "rawVectorFormat=ES93GenericFlatVectorsFormat(name=ES93GenericFlatVectorsFormat, format="
                                + "Lucene99FlatVectorsFormat(name=Lucene99FlatVectorsFormat, flatVectorScorer="
                                + "ES93GenericFlatVectorScorer(delegate=ESDefaultFlatVectorScorer(delegate="
                                + "Lucene99MemorySegmentFlatVectorsScorer()))), useDirectIO=false, onDiskMerge=false)"
                        )
                    )
                )
            )
        );
    }

    public void testInvalidVectorDimensions() {
        for (String quantizedFlatFormat : new String[] { "int4_hnsw", "int4_flat" }) {
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(
                    fieldMapping(
                        b -> new DenseVectorMappingBuilder().dims(5)
                            .index(true)
                            .similarity(VectorSimilarity.DOT_PRODUCT)
                            .elementType(ElementType.FLOAT)
                            .indexOptions(Map.of("type", quantizedFlatFormat))
                            .build(b)
                    )
                )
            );
            assertThat(e.getMessage(), containsString("only supports even dimensions"));
        }
    }

    public void testPushingDownExecutorAndThreads() {
        TestDenseVectorIndexOptions testIndexOptions = new TestDenseVectorIndexOptions(
            new DenseVectorFieldMapper.HnswIndexOptions(16, 200, -1, false)
        );
        var mapper = new DenseVectorFieldMapper.Builder("field", IndexVersion.current(), IndexMode.STANDARD, true, false, List.of(), false)
            .indexOptions(testIndexOptions)
            .dimensions(128)
            .elementType(ElementType.FLOAT)
            .build(MapperBuilderContext.root(false, false));
        final IndexSettings enabled = IndexSettingsModule.newIndexSettings(
            "foo",
            new DenseVectorTestSettingsBuilder().intraMergeParallelism(true).build()
        );
        final IndexSettings disabled = IndexSettingsModule.newIndexSettings(
            "foo",
            new DenseVectorTestSettingsBuilder().intraMergeParallelism(false).build()
        );
        // enabled with null tp
        mapper.getKnnVectorsFormatForField(new ES93HnswVectorsFormat(), enabled, null);
        assertEquals(1, testIndexOptions.passedNumMergeWorkers);
        assertNull(testIndexOptions.passedMergingExecutorService);
        // disabled with null tp
        mapper.getKnnVectorsFormatForField(new ES93HnswVectorsFormat(), disabled, null);
        assertEquals(1, testIndexOptions.passedNumMergeWorkers);
        assertNull(testIndexOptions.passedMergingExecutorService);
        // tiny tp, means we don't have extra threads for merging
        try (var tp = new TestThreadPool(getTestName(), Settings.builder().put(NODE_PROCESSORS_SETTING.getKey(), 1).build())) {
            mapper.getKnnVectorsFormatForField(new ES93HnswVectorsFormat(), enabled, tp);
            assertEquals(1, testIndexOptions.passedNumMergeWorkers);
            assertNull(testIndexOptions.passedMergingExecutorService);

            mapper.getKnnVectorsFormatForField(new ES93HnswVectorsFormat(), disabled, tp);
            assertEquals(1, testIndexOptions.passedNumMergeWorkers);
            assertNull(testIndexOptions.passedMergingExecutorService);
        }
        // big tp
        try (var tp = new TestThreadPool(getTestName(), Settings.builder().put(NODE_PROCESSORS_SETTING.getKey(), 10).build())) {
            mapper.getKnnVectorsFormatForField(new ES93HnswVectorsFormat(), enabled, tp);
            assertNotNull(testIndexOptions.passedMergingExecutorService);
            assertEquals(10, testIndexOptions.passedNumMergeWorkers);
        }
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        return new DenseVectorSyntheticSourceSupport();
    }

    @Override
    protected boolean supportsEmptyInputArray() {
        return false;
    }

    private static class DenseVectorSyntheticSourceSupport implements SyntheticSourceSupport {
        private final int vectorLength = between(5, 1000);
        private final ElementType elementType = randomFrom(ElementType.BYTE, ElementType.FLOAT, ElementType.BFLOAT16, ElementType.BIT);
        private final boolean indexed = randomBoolean();
        private final boolean indexOptionsSet = indexed && randomBoolean();

        @Override
        public SyntheticSourceExample example(int maxValues) throws IOException {
            Object value = switch (elementType) {
                case BYTE, BIT -> randomList(vectorLength, vectorLength, ESTestCase::randomByte);
                case FLOAT -> randomList(vectorLength, vectorLength, ESTestCase::randomFloat);
                case BFLOAT16 -> randomList(vectorLength, vectorLength, () -> BFloat16.truncateToBFloat16(randomFloat()));
            };
            return new SyntheticSourceExample(value, value, this::mapping);
        }

        private void mapping(XContentBuilder b) throws IOException {
            var mapping = new DenseVectorMappingBuilder().dims(elementType.dims(vectorLength)).index(indexed);
            if (indexed) {
                mapping.similarity(VectorSimilarity.L2_NORM);
            }
            if (elementType != ElementType.FLOAT || randomBoolean()) {
                mapping.elementType(elementType);
            }
            if (indexOptionsSet) {
                mapping.indexOptions(Map.of("type", "hnsw", "m", 5, "ef_construction", 50));
            }
            mapping.build(b);
        }

        @Override
        public List<SyntheticSourceInvalidExample> invalidExample() {
            return List.of();
        }
    }

    @Override
    public void testSyntheticSourceKeepArrays() {
        // The mapper expects to parse an array of values by default, it's not compatible with array of arrays.
    }

    /**
     * With {@code index.mapping.exclude_source_vectors}, on by default, {@code synthetic_source_keep} on a vector field itself is
     * ignored, as the vector is rebuilt from the index. A vector inside a kept object, nested object, or array of objects kept by the
     * index-level {@code arrays} setting stays in {@code _ignored_source} with it, as indexed and in place. This holds for existing
     * indices too, as the keep mode is only read when indexing.
     */
    public void testSyntheticSourceKeepOnExcludedVectorField() throws IOException {
        // from the version that writes _ignored_source in the coalesced format decoded below, also without its feature flag
        IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.IGNORED_SOURCE_COALESCED_ENTRIES,
            IndexVersion.current()
        );
        Settings settings = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .put(Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING.getKey(), "arrays")
            .build();
        DocumentMapper mapper = createMapperService(version, settings, mapping(b -> {
            b.startObject("arr").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.startObject("vector").field("type", "dense_vector").field("dims", 3).endObject();
            b.endObject().endObject();
            b.startObject("vector").field("type", "dense_vector").field("dims", 3).field("synthetic_source_keep", "all").endObject();
            b.startObject("obj").field("synthetic_source_keep", "all").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.startObject("vector").field("type", "dense_vector").field("dims", 3).endObject();
            b.endObject().endObject();
            b.startObject("nested").field("type", "nested").field("synthetic_source_keep", "all").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.startObject("vector").field("type", "dense_vector").field("dims", 3).endObject();
            b.endObject().endObject();
        })).documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startArray("arr");
            b.startObject().field("k", "first").endObject();
            b.startObject().field("k", "second").field("vector", List.of(1, 2, 3)).endObject();
            b.endArray();
            b.field("vector", List.of(1, 2, 3));
            b.startObject("obj").field("k", "foo").field("vector", List.of(1, 2, 3)).endObject();
            b.startArray("nested");
            b.startObject().field("k", "first").endObject();
            b.startObject().field("k", "second").field("vector", List.of(1, 2, 3)).endObject();
            b.endArray();
        }));
        Map<String, Object> ignoredSource = new HashMap<>();
        for (IndexableField field : doc.rootDoc().getFields(IgnoredSourceFieldMapper.NAME)) {
            for (var entry : IgnoredSourceFieldMapper.CoalescedIgnoredSourceEncoding.decodeAsMap(field.binaryValue())) {
                ignoredSource.putAll(entry.map());
            }
        }
        assertThat(
            ignoredSource,
            equalTo(
                Map.of(
                    "arr",
                    List.of(Map.of("k", "first"), Map.of("k", "second", "vector", List.of(1, 2, 3))),
                    "obj",
                    Map.of("k", "foo", "vector", List.of(1, 2, 3)),
                    "nested",
                    List.of(Map.of("k", "first"), Map.of("k", "second", "vector", List.of(1, 2, 3)))
                )
            )
        );
    }

    /** The post-filter threshold is user-settable, so it must reject anything outside [0, 1], including NaN. */
    public void testPostFilterSelectivityThresholdValidation() {
        Setting<Float> setting = DenseVectorFieldMapper.POST_FILTER_SELECTIVITY_THRESHOLD;
        assertEquals(PostFilterKnnQuery.DEFAULT_POST_FILTERING_THRESHOLD, setting.get(Settings.EMPTY), 0f);
        float valid = randomFloatBetween(0f, 1f, true);
        assertEquals(valid, setting.get(Settings.builder().put(setting.getKey(), valid).build()), 0f);
        for (String invalid : List.of("-0.1", "1.1", "NaN")) {
            expectThrows(IllegalArgumentException.class, () -> setting.get(Settings.builder().put(setting.getKey(), invalid).build()));
        }
    }

    /** {@code on_disk_merge} can be flipped by a mapping update: the index type stays the same, so the update is not rejected. */
    public void testOnDiskMergeIndexOptions() throws IOException {
        for (String type : onDiskMergeIndexTypes()) {
            MapperService mapperService = createMapperService(fieldMapping(b -> onDiskMergeMapping(b, type, null)));
            assertFalse(type + " defaults to off", onDiskMergeOf(mapperService));
            assertFormatCarriesOnDiskMerge(type, mapperService, false);

            merge(mapperService, fieldMapping(b -> onDiskMergeMapping(b, type, true)));
            assertTrue(type, onDiskMergeOf(mapperService));
            assertThat(type, mapperService.documentMapper().mappingSource().toString(), containsString("\"on_disk_merge\":true"));
            assertFormatCarriesOnDiskMerge(type, mapperService, true);

            merge(mapperService, fieldMapping(b -> onDiskMergeMapping(b, type, false)));
            assertFalse(type, onDiskMergeOf(mapperService));
            assertThat(type, mapperService.documentMapper().mappingSource().toString(), not(containsString("on_disk_merge")));
        }
    }

    /** The index types whose format must carry {@code on_disk_merge}; subclasses that provide other formats can drop some. */
    protected List<String> onDiskMergeIndexTypes() {
        return List.of("hnsw", "int8_hnsw", "int4_hnsw", "flat", "int8_flat", "int4_flat", "bbq_hnsw", "bbq_flat", "bbq_disk");
    }

    /** @param onDiskMerge the value of {@code on_disk_merge}, or {@code null} to leave it out */
    private static void onDiskMergeMapping(XContentBuilder b, String type, Boolean onDiskMerge) throws IOException {
        Map<String, Object> indexOptions = new HashMap<>();
        indexOptions.put("type", type);
        if (onDiskMerge != null) {
            indexOptions.put("on_disk_merge", onDiskMerge);
        }
        new DenseVectorMappingBuilder().dims(64).index(true).indexOptions(indexOptions).build(b);
    }

    /**
     * {@code bbq_disk} is skipped: its format is built by its plugin, the server class throws a license error here,
     * and the plugin's {@code DirectIOIT} covers that hand-off.
     */
    private static void assertFormatCarriesOnDiskMerge(String type, MapperService mapperService, boolean onDiskMerge) {
        if (type.equals("bbq_disk")) {
            return;
        }
        Codec codec = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null).codec("default");
        KnnVectorsFormat format = ((PerFieldKnnVectorsFormat) codec.knnVectorsFormat()).getKnnVectorsFormatForField("field");
        assertThat(type, format, hasToString(containsString("onDiskMerge=" + onDiskMerge)));
    }

    private static boolean onDiskMergeOf(MapperService mapperService) {
        return getIndexOptions(mapperService, "field", DenseVectorFieldMapper.DenseVectorIndexOptions.class).isOnDiskMerge();
    }

    private static class TestDenseVectorIndexOptions extends DenseVectorFieldMapper.DenseVectorIndexOptions {

        private final DenseVectorFieldMapper.DenseVectorIndexOptions inner;
        private ExecutorService passedMergingExecutorService;
        private int passedNumMergeWorkers = -1;

        TestDenseVectorIndexOptions(DenseVectorFieldMapper.DenseVectorIndexOptions inner) {
            super(inner.type, inner.isOnDiskMerge());
            this.inner = inner;
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            this.passedMergingExecutorService = mergingExecutorService;
            this.passedNumMergeWorkers = numMergeWorkers;
            return inner.getVectorsFormat(elementType, mergingExecutorService, numMergeWorkers, quantizerExecutorService);
        }

        @Override
        public boolean updatableTo(DenseVectorFieldMapper.DenseVectorIndexOptions update) {
            return inner.updatableTo(update);
        }

        @Override
        boolean doEquals(DenseVectorFieldMapper.DenseVectorIndexOptions other) {
            return inner.equals(other);
        }

        @Override
        int doHashCode() {
            return inner.hashCode();
        }

        @Override
        public boolean isFlat() {
            return inner.isFlat();
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            inner.doXContentFragment(builder, params);
        }
    }
}
