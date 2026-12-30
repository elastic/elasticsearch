/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderStatus;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Data source plugin that provides Parquet format support for ESQL external data sources.
 *
 * <p>This plugin provides:
 * <ul>
 *   <li>Parquet format reader for reading Parquet files from any storage provider</li>
 * </ul>
 *
 * <p>The Parquet format reader uses Apache Parquet's native ParquetFileReader with
 * Iceberg's schema conversion utilities. It supports:
 * <ul>
 *   <li>Schema discovery from Parquet file metadata</li>
 *   <li>Column projection for efficient reads</li>
 *   <li>Batch reading with configurable batch sizes</li>
 *   <li>Direct conversion to ESQL Page format</li>
 * </ul>
 *
 * <p>Heavy dependencies (Parquet, Hadoop, Iceberg, Arrow) are isolated in this module
 * to avoid jar hell issues in the core ESQL plugin.
 */
public class ParquetDataSourcePlugin extends Plugin implements DataSourcePlugin {

    /**
     * Must list every extension {@code ParquetFormatReader#fileExtensions()} accepts. Spec extensions register
     * eagerly at module construction; reader-declared ones register lazily, inside the supplier that instantiates
     * the reader. An extension declared only there is therefore unclaimable until something forces that reader
     * into existence, and invisible to {@code DataSourceCapabilities} throughout. Parquet claims one per-dataset
     * configuration key, {@code schema_max_fields}.
     */
    @Override
    public Set<FormatSpec> formatSpecs() {
        return Set.of(
            new FormatSpec(
                FormatNameResolver.FORMAT_PARQUET,
                Set.copyOf(ParquetFormatReader.FILE_EXTENSIONS),
                ParquetFormatReader.RECOGNIZED_KEYS,
                ParquetFormatReader::validateConfig
            )
        );
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(FormatNameResolver.FORMAT_PARQUET, new FormatReaderFactory() {
            @Override
            public FormatReader create(Settings s, BlockFactory blockFactory) {
                return new ParquetFormatReader(s, blockFactory);
            }

            @Override
            public FormatReader create(Settings s, BlockFactory blockFactory, NodeByteBudget nodeByteBudget) {
                return new ParquetFormatReader(s, blockFactory, nodeByteBudget);
            }

            @Override
            public FormatReader create(
                Settings s,
                BlockFactory blockFactory,
                @Nullable NodeByteBudget nodeByteBudget,
                @Nullable ExternalByteCache externalByteCache
            ) {
                return new ParquetFormatReader(s, blockFactory, nodeByteBudget, externalByteCache);
            }
        });
    }

    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        return formatReaderProfileVariants().stream().map(ProfileSchema.Variant::namedWriteableEntry).toList();
    }

    @Override
    public List<ProfileSchema.Variant<FormatReaderStatus>> formatReaderProfileVariants() {
        return List.of(
            ProfileSchema.Variant.fromEntry(FormatReaderStatus.class, ParquetReaderStatus.ENTRY, ParquetReaderStatus.PROFILE_SCHEMA)
        );
    }
}
