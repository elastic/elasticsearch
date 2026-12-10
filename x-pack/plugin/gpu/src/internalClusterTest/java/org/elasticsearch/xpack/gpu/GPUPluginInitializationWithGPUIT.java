/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.gpu;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.gpu.GPUSupport;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldTypeTests;
import org.elasticsearch.index.mapper.vectors.VectorsFormatProvider;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.After;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.xpack.gpu.TestVectorsFormatUtils.randomGPUSupportedSimilarity;

public class GPUPluginInitializationWithGPUIT extends ESIntegTestCase {

    private static class TestGPUSupport implements GPUSupport {
        @Override
        public boolean isSupported() {
            return true;
        }

        @Override
        public long getTotalGpuMemory() {
            return 8 * 1024 * 1024 * 1024L;
        }

        @Override
        public String getGpuName() {
            return "TestGPU";
        }
    }

    private static boolean isGpuIndexingFeatureAllowed = true;
    private static GPUPlugin.GpuMode gpuMode = GPUPlugin.GpuMode.AUTO;

    public static class TestGPUPlugin extends GPUPlugin {

        public TestGPUPlugin() {
            super(Settings.builder().put("vectors.indexing.use_gpu", gpuMode.name()).build(), new TestGPUSupport());
        }

        @Override
        protected boolean isGpuIndexingFeatureAllowed() {
            return GPUPluginInitializationWithGPUIT.isGpuIndexingFeatureAllowed;
        }

        @Override
        public List<ActionPlugin.ActionHandler> getActions() {
            // Skip registering xpack usage/info actions in this test as they require XPackLicenseState
            return List.of();
        }
    }

    @After
    public void reset() {
        isGpuIndexingFeatureAllowed = true;
        gpuMode = GPUPlugin.GpuMode.AUTO;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(TestGPUPlugin.class);
    }

    // AUTO mode tests
    public void testAutoModeSupportedVectorType() {
        gpuMode = GPUPlugin.GpuMode.AUTO;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNotNull(format);
    }

    public void testAutoModeUnsupportedVectorType() {
        gpuMode = GPUPlugin.GpuMode.AUTO;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomFlatIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    public void testAutoModeUnsupportedElementType() {
        gpuMode = GPUPlugin.GpuMode.AUTO;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();
        final var unsupportedElementType = randomFrom(
            DenseVectorFieldMapper.ElementType.BYTE,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            DenseVectorFieldMapper.ElementType.BIT
        );

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            unsupportedElementType,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    public void testAutoModeLicenseNotSupported() {
        gpuMode = GPUPlugin.GpuMode.AUTO;
        isGpuIndexingFeatureAllowed = false;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    // TRUE mode tests
    public void testTrueModeSupportedVectorType() {
        gpuMode = GPUPlugin.GpuMode.TRUE;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNotNull(format);
    }

    public void testTrueModeUnsupportedVectorType() {
        gpuMode = GPUPlugin.GpuMode.TRUE;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomFlatIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    public void testTrueModeUnsupportedElementType() {
        gpuMode = GPUPlugin.GpuMode.TRUE;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();
        final var unsupportedElementType = randomFrom(
            DenseVectorFieldMapper.ElementType.BYTE,
            DenseVectorFieldMapper.ElementType.BFLOAT16,
            DenseVectorFieldMapper.ElementType.BIT
        );

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            unsupportedElementType,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    public void testTrueModeLicenseNotSupported() {
        gpuMode = GPUPlugin.GpuMode.TRUE;
        isGpuIndexingFeatureAllowed = false;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    // FALSE mode tests
    public void testFalseModeNeverUsesGpu() {
        gpuMode = GPUPlugin.GpuMode.FALSE;

        GPUPlugin gpuPlugin = internalCluster().getInstance(TestGPUPlugin.class);
        VectorsFormatProvider vectorsFormatProvider = gpuPlugin.getVectorsFormatProvider();

        createIndex("index1");
        IndexSettings settings = getIndexSettings();
        final var indexOptions = DenseVectorFieldTypeTests.randomGpuSupportedIndexOptions();

        var format = vectorsFormatProvider.getKnnVectorsFormat(
            settings,
            indexOptions,
            randomGPUSupportedSimilarity(indexOptions.getType()),
            DenseVectorFieldMapper.ElementType.FLOAT,
            null,
            1,
            null,
            NoopCircuitBreaker.INSTANCE
        );
        assertNull(format);
    }

    private IndexSettings getIndexSettings() {
        ensureGreen("index1");
        IndexSettings settings = null;
        for (IndicesService service : internalCluster().getInstances(IndicesService.class)) {
            IndexService indexService = service.indexService(resolveIndex("index1"));
            if (indexService != null) {
                settings = indexService.getIndexSettings();
                break;
            }
        }
        assertNotNull(settings);
        return settings;
    }

}
