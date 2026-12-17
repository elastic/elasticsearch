/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;

import java.util.List;

public class ColumnarDocValuesFormatSelectorTests extends ESTestCase {

    public void testUsesColumnarForStrictColumnarModes() {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            assertTrue("mode=" + mode, ColumnarDocValuesFormatSelector.useColumnarCodec(indexSettings(mode, randomEligibleVersion())));
        }
    }

    public void testNotUsedForNonStrictColumnarModes() {
        for (IndexMode mode : List.of(IndexMode.STANDARD, IndexMode.TIME_SERIES, IndexMode.LOGSDB)) {
            assertFalse("mode=" + mode, ColumnarDocValuesFormatSelector.useColumnarCodec(indexSettings(mode, IndexVersion.current())));
        }
    }

    public void testVersionBoundary() {
        final IndexVersion justBefore = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG);
        assertFalse(ColumnarDocValuesFormatSelector.useColumnarCodec(indexSettings(IndexMode.COLUMNAR, justBefore)));
        assertTrue(
            ColumnarDocValuesFormatSelector.useColumnarCodec(
                indexSettings(IndexMode.COLUMNAR, IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG)
            )
        );
    }

    public void testWriteVersionFollowsTheIndexVersionCreated() {
        final IndexVersion beforeSkip = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX);
        final IndexVersion beforeValuesLength = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_VALUES_LENGTH);
        final IndexVersion beforeNoNullSlots = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_NO_NULL_SLOTS);
        final IndexVersion beforeFilter = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER);
        assertEquals(FormatVersion.BASELINE, ColumnarDocValuesFormatSelector.writeVersion(beforeSkip));
        assertEquals(
            FormatVersion.BASELINE,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG, beforeSkip)
            )
        );
        assertEquals(
            FormatVersion.VERSION_SKIP_INDEX_PLAIN,
            ColumnarDocValuesFormatSelector.writeVersion(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX)
        );
        assertEquals(
            FormatVersion.VERSION_SKIP_INDEX_PLAIN,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX, beforeValuesLength)
            )
        );
        assertEquals(
            FormatVersion.VERSION_VALUES_LENGTH,
            ColumnarDocValuesFormatSelector.writeVersion(IndexVersions.COLUMNAR_VALUES_LENGTH)
        );
        assertEquals(
            FormatVersion.VERSION_VALUES_LENGTH,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_VALUES_LENGTH, beforeNoNullSlots)
            )
        );
        assertEquals(
            FormatVersion.VERSION_NO_NULL_SLOTS,
            ColumnarDocValuesFormatSelector.writeVersion(IndexVersions.COLUMNAR_NO_NULL_SLOTS)
        );
        assertEquals(
            FormatVersion.VERSION_NO_NULL_SLOTS,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_NO_NULL_SLOTS, beforeFilter)
            )
        );
        assertEquals(
            FormatVersion.VERSION_MEMBERSHIP_FILTER,
            ColumnarDocValuesFormatSelector.writeVersion(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)
        );
        assertEquals(
            FormatVersion.VERSION_MEMBERSHIP_FILTER,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(
                    IndexVersions.COLUMNAR_MEMBERSHIP_FILTER,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_SUMMARY_COUNTS_EVERY_VALUE)
                )
            )
        );
        assertEquals(
            FormatVersion.CURRENT,
            ColumnarDocValuesFormatSelector.writeVersion(IndexVersions.COLUMNAR_SUMMARY_COUNTS_EVERY_VALUE)
        );
        assertEquals(
            FormatVersion.CURRENT,
            ColumnarDocValuesFormatSelector.writeVersion(
                IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_SUMMARY_COUNTS_EVERY_VALUE, IndexVersion.current())
            )
        );
    }

    /** An index written without null slots has mappers that drop every null, so none reaches the codec. */
    public void testAnIndexWrittenWithoutNullSlotsDropsNulls() {
        final IndexVersion created = IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_NO_NULL_SLOTS, IndexVersion.current());
        assertTrue(ColumnarDocValuesFormatSelector.writeVersion(created).onOrAfter(FormatVersion.VERSION_NO_NULL_SLOTS));
        assertTrue(ColumnarNullPolicy.dropsNulls(randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR), created));
    }

    private static IndexVersion randomEligibleVersion() {
        return IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG, IndexVersion.current());
    }

    public void testTheFormatEndsChunksOnTheIndexBlockWindows() {
        assertEquals(ColumNARDocValuesFormat.DEFAULT_BLOCK_WINDOW_SIZE, selectFormat(Settings.EMPTY).blockWindowSize());
        final int size = 1 << between(12, 16);
        assertEquals(
            size,
            selectFormat(Settings.builder().put(ColumnarDocValuesFormatSelector.BLOCK_WINDOW_SIZE_SETTING.getKey(), size).build())
                .blockWindowSize()
        );
    }

    public void testTheBlockWindowSizeIsAPowerOfTwoInRange() {
        for (int size : new int[] { 2048, 5000, 16383, 1 << 17 }) {
            final Settings settings = Settings.builder()
                .put(ColumnarDocValuesFormatSelector.BLOCK_WINDOW_SIZE_SETTING.getKey(), size)
                .build();
            expectThrows(IllegalArgumentException.class, () -> ColumnarDocValuesFormatSelector.BLOCK_WINDOW_SIZE_SETTING.get(settings));
        }
        for (int size : new int[] { 4096, 16384, 1 << 16 }) {
            final Settings settings = Settings.builder()
                .put(ColumnarDocValuesFormatSelector.BLOCK_WINDOW_SIZE_SETTING.getKey(), size)
                .build();
            assertEquals(size, (int) ColumnarDocValuesFormatSelector.BLOCK_WINDOW_SIZE_SETTING.get(settings));
        }
    }

    private static ColumNARDocValuesFormat selectFormat(final Settings extra) {
        final IndexSettings settings = indexSettings(IndexMode.COLUMNAR, randomEligibleVersion(), extra);
        return (ColumNARDocValuesFormat) ColumnarDocValuesFormatSelector.select(
            settings,
            field -> ColumnarFieldType.STRING,
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT)
        );
    }

    private static IndexSettings indexSettings(final IndexMode mode, final IndexVersion version) {
        return indexSettings(mode, version, Settings.EMPTY);
    }

    private static IndexSettings indexSettings(final IndexMode mode, final IndexVersion version, final Settings extra) {
        final Settings.Builder builder = Settings.builder()
            .put(extra)
            .put(IndexMetadata.SETTING_VERSION_CREATED, version)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0);
        if (mode != IndexMode.STANDARD) {
            builder.put("index.mode", mode.getName());
        }
        if (mode == IndexMode.TIME_SERIES) {
            builder.put("index.routing_path", "dimension");
        }
        final IndexMetadata metadata = IndexMetadata.builder("test").settings(builder).build();
        return new IndexSettings(metadata, Settings.EMPTY);
    }
}
