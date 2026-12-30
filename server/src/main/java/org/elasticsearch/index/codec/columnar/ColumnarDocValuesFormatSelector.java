/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.codecs.DocValuesFormat;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldTypeSelector;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericPipelineSelector;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;

/**
 * Decides whether an index is eligible for the ColumNAR doc values codec, based on its index mode and index
 * version. The per-field decision of which fields use the codec is made by the caller.
 */
public final class ColumnarDocValuesFormatSelector {

    /**
     * Documents in a block window of an index written with the ColumNAR codec, a power of two. Columns end their
     * chunks where a window starts, so a reader working through one window decompresses only its chunks.
     */
    public static final Setting<Integer> BLOCK_WINDOW_SIZE_SETTING = Setting.intSetting(
        "index.columnar.block_window_size",
        ColumNARDocValuesFormat.DEFAULT_BLOCK_WINDOW_SIZE,
        ColumNARDocValuesFormat.MIN_BLOCK_WINDOW_SIZE,
        value -> {
            if (value > ColumNARDocValuesFormat.MAX_BLOCK_WINDOW_SIZE || Integer.bitCount(value) != 1) {
                throw new IllegalArgumentException(
                    "[index.columnar.block_window_size] must be a power of two no larger than ["
                        + ColumNARDocValuesFormat.MAX_BLOCK_WINDOW_SIZE
                        + "], got ["
                        + value
                        + "]"
                );
            }
        },
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    private ColumnarDocValuesFormatSelector() {}

    /**
     * The codec for an eligible index, or {@code null} for one that is not.
     *
     * <p>How a column is written is a per-field choice, so the format is built with bridges to the mapper
     * rather than with one set of options for every field: what suits a field of a handful of repeated
     * terms is not what suits one whose values are long and all different, and a counter compresses
     * differently from a gauge. The format is therefore built per index, since the bridges close over that
     * index's mapping.
     *
     * @param indexSettings the index settings to base the decision on
     * @param fieldTypes    what kind of column each field routed here is written as
     * @param pipelines     which pipeline to encode a numeric column with, asked once per field
     * @param stringOptions what to write a string column with, asked once per field
     */
    @Nullable
    public static DocValuesFormat select(
        final IndexSettings indexSettings,
        final ColumnarFieldTypeSelector fieldTypes,
        final NumericPipelineSelector pipelines,
        final StringColumnOptionsSelector stringOptions
    ) {
        if (useColumnarCodec(indexSettings) == false) {
            return null;
        }
        return new ColumNARDocValuesFormat(
            pipelines,
            fieldTypes,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            stringOptions,
            writeVersion(indexSettings.getIndexVersionCreated()),
            indexSettings.getValue(BLOCK_WINDOW_SIZE_SETTING)
        );
    }

    /**
     * The layout new segments of an index are written in. An index created before
     * {@link IndexVersions#COLUMNAR_PLAIN_SKIP_LIST}, {@link IndexVersions#COLUMNAR_PLAIN_CHUNK_RANGE_SKIP},
     * {@link IndexVersions#COLUMNAR_MEMBERSHIP_FILTER},
     * {@link IndexVersions#COLUMNAR_NO_NULL_SLOTS}, {@link IndexVersions#COLUMNAR_VALUES_LENGTH}, or
     * {@link IndexVersions#COLUMNAR_PLAIN_SKIP_INDEX}, keeps the layout its nodes could all read when it was created, so a node that
     * does not know the newer one never receives it. Every segment of an index is written in the one layout, so a merge never takes
     * inputs of an older one.
     *
     * <p>{@link IndexVersions#COLUMNAR_NO_NULL_SLOTS} comes after {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS}, so an index
     * written in {@link FormatVersion#VERSION_NO_NULL_SLOTS} or later has mappers that drop every null.
     */
    static FormatVersion writeVersion(final IndexVersion indexVersionCreated) {
        if (indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_PLAIN_SKIP_LIST)) {
            return FormatVersion.VERSION_PLAIN_SKIP_LIST;
        }
        if (indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP)) {
            return FormatVersion.VERSION_PLAIN_CHUNK_RANGES;
        }
        if (indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)) {
            return FormatVersion.VERSION_MEMBERSHIP_FILTER;
        }
        if (indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_NO_NULL_SLOTS)) {
            return FormatVersion.VERSION_NO_NULL_SLOTS;
        }
        if (indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_VALUES_LENGTH)) {
            return FormatVersion.VERSION_VALUES_LENGTH;
        }
        return indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX)
            ? FormatVersion.VERSION_SKIP_INDEX_PLAIN
            : FormatVersion.BASELINE;
    }

    /**
     * @param indexSettings the index settings to base the decision on
     * @return {@code true} if the ColumNAR codec is eligible for the given index
     */
    public static boolean useColumnarCodec(final IndexSettings indexSettings) {
        return indexSettings.getMode().isStrictColumnar()
            && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG);
    }
}
