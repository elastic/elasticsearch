/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;

/**
 * Factory for creating {@link FormatReader} instances.
 * This functional interface allows data source plugins to provide
 * format reader implementations without exposing implementation details.
 */
@FunctionalInterface
public interface FormatReaderFactory {

    /**
     * Creates a new format reader instance.
     *
     * @param settings Elasticsearch settings for configuration
     * @param blockFactory factory for creating data blocks
     * @return a new format reader instance
     */
    FormatReader create(Settings settings, BlockFactory blockFactory);

    /**
     * Creates a reader with the node-wide byte budget. Default forwards to
     * {@link #create(Settings, BlockFactory)}. Parquet uses {@code nodeByteBudget} so CRR tickets
     * share the same cap as look-ahead {@code tryAdmit}.
     */
    default FormatReader create(Settings settings, BlockFactory blockFactory, @Nullable NodeByteBudget nodeByteBudget) {
        return create(settings, blockFactory);
    }

    /**
     * Creates a reader with the node-wide byte budget and optional external raw-byte cache
     * (e.g., an SSD/disk {@link ExternalByteCache} replacing JVM-heap footer byte caching).
     * Default forwards to {@link #create(Settings, BlockFactory, NodeByteBudget)}.
     */
    default FormatReader create(
        Settings settings,
        BlockFactory blockFactory,
        @Nullable NodeByteBudget nodeByteBudget,
        @Nullable ExternalByteCache externalByteCache
    ) {
        return create(settings, blockFactory, nodeByteBudget);
    }
}
