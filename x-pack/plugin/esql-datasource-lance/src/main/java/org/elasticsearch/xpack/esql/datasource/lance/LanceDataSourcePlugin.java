/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.NodeByteBudgetService;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;

import java.util.Map;
import java.util.Set;

/** Registers the snapshot-gated Lance subset without treating generic manifest files as standalone datasets. */
public class LanceDataSourcePlugin extends Plugin implements DataSourcePlugin {
    private static final FeatureFlag LANCE = new FeatureFlag("esql_external_lance");

    @Override
    public Set<FormatSpec> formatSpecs() {
        // .manifest is generic; a registered dataset selects the Lance reader explicitly.
        return LANCE.isEnabled()
            ? Set.of(
                new FormatSpec("lance", Set.of(), Set.of(LanceSnapshots.VERSION), LanceSnapshots::requestedVersion, LanceSnapshots::resolve)
            )
            : Set.of();
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return LANCE.isEnabled()
            ? Map.of(
                "lance",
                (s, blocks) -> new LanceFormatReader(
                    blocks,
                    null,
                    ParsedFooterCache.fromSettings(s, LanceManifest::estimatedBytes),
                    NodeByteBudgetService.forHeap()
                )
            )
            : Map.of();
    }
}
