/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.gpu;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.gpu.CuVSGPUSupport;
import org.elasticsearch.gpu.GPUSupport;
import org.elasticsearch.gpu.codec.ES92GpuHnswSQVectorsFormat;
import org.elasticsearch.gpu.codec.ES92GpuHnswVectorsFormat;
import org.elasticsearch.gpu.codec.ES97GpuHnswBBQVectorsFormat;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorIndexType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapperTests;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;

public class GPUDenseVectorFieldMapperTests extends DenseVectorFieldMapperTests {

    static final GPUSupport gpuSupport = CuVSGPUSupport.instance();

    @BeforeClass
    public static void setup() {
        assumeTrue("cuvs not supported", gpuSupport.isSupported());
    }

    @Override
    protected Collection<Plugin> getPlugins() {
        return Collections.singletonList(newGpuPlugin());
    }

    private static GPUPlugin newGpuPlugin() {
        return new GPUPlugin(Settings.EMPTY, gpuSupport) {
            @Override
            protected boolean isGpuIndexingFeatureAllowed() {
                return true;
            }
        };
    }

    @Override
    public void testKnnVectorsFormat() throws IOException {
        // TODO improve test with custom parameters
        KnnVectorsFormat knnVectorsFormat = getKnnVectorsFormat("hnsw");
        String expectedStr = "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, "
            + "maxConn=12, beamWidth=22, flatVectorFormat=Lucene99FlatVectorsFormat)";
        assertEquals(expectedStr, knnVectorsFormat.toString());
    }

    @Override
    public void testKnnQuantizedHNSWVectorsFormat() throws IOException {
        // TOD improve the test with custom parameters
        KnnVectorsFormat knnVectorsFormat = getKnnVectorsFormat("int8_hnsw");
        String expectedStr = "ES814HnswScalarQuantizedVectorsFormat(name=ES814HnswScalarQuantizedVectorsFormat, "
            + "maxConn=12, beamWidth=22, flatVectorFormat=ES814ScalarQuantizedVectorsFormat";
        assertThat(knnVectorsFormat.toString(), startsWith(expectedStr));
    }

    @Override
    public void testKnnBBQHNSWVectorsFormat() throws IOException {
        MapperService mapperService = createMapperService(indexOptionsMapping("bbq_hnsw"));
        String expectedStr = "ES93HnswBinaryQuantizedVectorsFormat(name=ES93HnswBinaryQuantizedVectorsFormat, "
            + "maxConn=12, beamWidth=22, hnswGraphThreshold=300, flatVectorFormat=ES93BinaryQuantizedVectorsFormat";
        assertThat(getKnnVectorsFormat(mapperService).toString(), startsWith(expectedStr));

        // The mapper wraps the format, and the GPU format has the same name and string as the CPU one, so check that the
        // plugin provides the GPU format for this field
        DenseVectorFieldMapper.DenseVectorFieldType fieldType = (DenseVectorFieldMapper.DenseVectorFieldType) mapperService.fieldType(
            "field"
        );
        KnnVectorsFormat pluginFormat = newGpuPlugin().getVectorsFormatProvider()
            .getKnnVectorsFormat(
                mapperService.getIndexSettings(),
                fieldType.getIndexOptions(),
                fieldType.similarity(),
                fieldType.getElementType(),
                null,
                1,
                null
            );
        assertThat(pluginFormat, instanceOf(ES97GpuHnswBBQVectorsFormat.class));
    }

    /**
     * The GPU formats for hnsw and int8_hnsw don't support {@code on_disk_merge} yet, as {@link GPUPlugin} doesn't pass it
     * to them, so the test only covers the index types whose formats carry it.
     */
    @Override
    protected List<String> onDiskMergeIndexTypes() {
        return super.onDiskMergeIndexTypes().stream()
            .filter(type -> type.equals("hnsw") == false && type.equals("int8_hnsw") == false)
            .toList();
    }

    /**
     * {@link GPUPlugin} replaces the formats of float fields with hnsw, int8_hnsw and bbq_hnsw index types with GPU formats,
     * which report their own names and translate {@code m} and {@code ef_construction} to CAGRA graph degrees.
     */
    @Override
    protected String expectedHnswFormatPrefix(
        ElementType elementType,
        VectorIndexType indexType,
        String formatName,
        int maxConn,
        int beamWidth
    ) {
        if (elementType != ElementType.FLOAT || indexType == null) {
            return super.expectedHnswFormatPrefix(elementType, indexType, formatName, maxConn, beamWidth);
        }
        String gpuFormatName = switch (indexType) {
            case HNSW -> ES92GpuHnswVectorsFormat.NAME;
            case INT8_HNSW -> ES92GpuHnswSQVectorsFormat.NAME;
            case BBQ_HNSW -> ES97GpuHnswBBQVectorsFormat.NAME;
            case INT4_HNSW, FLAT, INT8_FLAT, INT4_FLAT, BBQ_FLAT, BBQ_DISK -> null;
        };
        if (gpuFormatName == null) {
            return super.expectedHnswFormatPrefix(elementType, indexType, formatName, maxConn, beamWidth);
        }
        return super.expectedHnswFormatPrefix(
            elementType,
            indexType,
            gpuFormatName,
            ES92GpuHnswVectorsFormat.cagraGraphDegree(maxConn),
            ES92GpuHnswVectorsFormat.cagraIntermediateGraphDegree(maxConn, beamWidth)
        );
    }

    @Override
    protected void randomFetchTestFieldConfig(XContentBuilder b) throws IOException {
        b.field("type", "dense_vector").field("dims", randomIntBetween(2, 4096)).field("element_type", "float");
        if (randomBoolean()) {
            // GPU int8_hnsw does not support max_inner_product
            VectorSimilarity similarity = randomValueOtherThan(
                VectorSimilarity.MAX_INNER_PRODUCT,
                () -> randomFrom(VectorSimilarity.values())
            );
            b.field("index", true).field("similarity", similarity.toString());
        }
    }

    private KnnVectorsFormat getKnnVectorsFormat(String indexOptionsType) throws IOException {
        return getKnnVectorsFormat(createMapperService(indexOptionsMapping(indexOptionsType)));
    }

    private XContentBuilder indexOptionsMapping(String indexOptionsType) throws IOException {
        final int dims = randomIntBetween(128, 4096);
        return fieldMapping(b -> {
            b.field("type", "dense_vector");
            b.field("dims", dims);
            b.field("index", true);
            b.field("similarity", "dot_product");
            b.startObject("index_options");
            b.field("type", indexOptionsType);
            b.endObject();
        });
    }

    private static KnnVectorsFormat getKnnVectorsFormat(MapperService mapperService) {
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        Codec codec = codecService.codec("default");
        assertThat(codec, instanceOf(PerFieldMapperCodec.class));
        return ((PerFieldMapperCodec) codec).getKnnVectorsFormatForField("field");
    }
}
