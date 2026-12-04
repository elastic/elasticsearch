/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.codec.columnar;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;

/**
 * Describes one doc-values layout in a duel: the index mode and settings that select it, the expected
 * {@code FieldInfo} format name, and whether the ColumNAR selector guard must be asserted for it. The two layouts
 * under test are the {@link #es819} baseline and the {@link #columnar} ColumNAR contender, both in the same
 * strict columnar index mode.
 */
public final class DuelIndexConfig {

    private final String indexName;
    private final String layoutLabel;
    private final Settings settings;
    private final String expectedDocValuesFormatName;
    private final boolean enforceColumnarSelectorGuard;

    private DuelIndexConfig(
        final String indexName,
        final String layoutLabel,
        final Settings settings,
        final String expectedDocValuesFormatName,
        boolean enforceColumnarSelectorGuard
    ) {
        this.indexName = indexName;
        this.layoutLabel = layoutLabel;
        this.settings = settings;
        this.expectedDocValuesFormatName = expectedDocValuesFormatName;
        this.enforceColumnarSelectorGuard = enforceColumnarSelectorGuard;
    }

    /**
     * A strict columnar index created just before {@link IndexVersions#COLUMNAR_CODEC_NO_FEATURE_FLAG}, the last version whose
     * columnar indices write doc values with ES819 rather than the ColumNAR codec.
     */
    public static DuelIndexConfig es819(final String indexName, final IndexMode mode) {
        return new DuelIndexConfig(
            indexName,
            "es819/" + mode.getName(),
            baseSettings(mode).put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
                .put(
                    IndexMetadata.SETTING_VERSION_CREATED,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG)
                )
                .build(),
            "ES8193TSDB",
            false
        );
    }

    /**
     * A strict columnar index whose doc values the ColumNAR codec writes, created at the current version. It drops the null elements of
     * an array, which the {@link #es819} baseline keeps, so it only takes part in a duel whose documents have none.
     */
    public static DuelIndexConfig columnarAtCurrentVersion(final String indexName, final IndexMode mode) {
        return new DuelIndexConfig(
            indexName,
            "columnar/" + mode.getName(),
            baseSettings(mode).put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true).build(),
            "ColumNAR",
            true
        );
    }

    /**
     * A strict columnar index whose doc values the ColumNAR codec writes, created just before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG}. It keeps the null elements of an array like the {@link #es819}
     * baseline, so the two layouts differ only in the codec, which is what a duel compares.
     */
    public static DuelIndexConfig columnar(final String indexName, final IndexMode mode) {
        return new DuelIndexConfig(
            indexName,
            "columnar/" + mode.getName(),
            baseSettings(mode).put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
                .put(
                    IndexMetadata.SETTING_VERSION_CREATED,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG)
                )
                .build(),
            "ColumNAR",
            true
        );
    }

    /**
     * @param newIndexName the index name for the copy
     * @return a copy of this layout under a different index name, used to create a second baseline index for
     *         baseline-versus-baseline validation. Every other part of the contract is preserved.
     */
    public DuelIndexConfig withIndexName(final String newIndexName) {
        return new DuelIndexConfig(newIndexName, layoutLabel, settings, expectedDocValuesFormatName, enforceColumnarSelectorGuard);
    }

    public String indexName() {
        return indexName;
    }

    public String layoutLabel() {
        return layoutLabel;
    }

    /**
     * @return the index settings. Built-in layouts use a single shard, disable the query cache, and pin
     *         {@code index.use_time_series_doc_values_format} so the randomized framework cannot flip a layout
     *         onto a different codec.
     */
    public Settings settings() {
        return settings;
    }

    /**
     * @return the doc-values format name this layout must record for the field on every segment, so a
     *         duel can assert the exact codec that encoded it rather than only that it differs from ColumNAR.
     */
    public String expectedDocValuesFormatName() {
        return expectedDocValuesFormatName;
    }

    /**
     * @return whether the duel must assert {@link org.elasticsearch.index.codec.columnar.ColumnarDocValuesFormatSelector}
     *         engages for this layout. Only a ColumNAR-backed layout requests the guard, so the selector assertion
     *         applies to it and not to other codecs.
     */
    public boolean enforcesColumnarSelectorGuard() {
        return enforceColumnarSelectorGuard;
    }

    private static Settings.Builder baseSettings(final IndexMode mode) {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), mode.getName())
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            .put("index.queries.cache.enabled", false);
    }
}
