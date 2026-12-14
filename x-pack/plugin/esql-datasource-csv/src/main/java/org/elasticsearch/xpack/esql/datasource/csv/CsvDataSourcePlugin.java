/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderStatus;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Data source plugin that provides CSV and TSV format support for ESQL external data sources.
 *
 * <p>This plugin registers two format readers:
 * <ul>
 *   <li>{@code csv} — comma-delimited ({@code .csv} files)</li>
 *   <li>{@code tsv} — tab-delimited ({@code .tsv} files)</li>
 * </ul>
 *
 * <p>Eligible reads parse logical records straight into typed {@code Block} builders (the
 * direct-to-block path, gated by {@link #CSV_DIRECT_BLOCK_ENABLED}); all other reads fall back to
 * Jackson's CSV parser. Both paths produce equivalent output and support:
 * <ul>
 *   <li>Schema discovery from file headers (column_name:type_name format)</li>
 *   <li>Column projection for efficient reads</li>
 *   <li>Batch reading with configurable batch sizes</li>
 *   <li>Direct conversion to ESQL Page format</li>
 * </ul>
 *
 * <p>The Jackson CSV dependency is isolated in this module to keep
 * the core ESQL plugin free of third-party format libraries.
 */
public class CsvDataSourcePlugin extends Plugin implements DataSourcePlugin {

    /**
     * Per-dataset configuration keys accepted by the CSV/TSV format reader.
     * Must stay in sync with {@code CsvFormatReader.RECOGNIZED_KEYS}; verified
     * by {@code CsvFormatReaderRecognizedKeysTests.testFormatSpecConfigKeysMatchRecognizedKeys}.
     *
     * <p>{@code schema_sample_size} is present here but absent from Parquet's equivalent set —
     * sampling is only meaningful for text formats. At PUT time,
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator} only admits it
     * via this format-specific key set: it is rejected for Parquet when the format is known, and
     * rejected with a pin-the-{@code format} hint when the format cannot be determined.
     */
    static final Set<String> FORMAT_CONFIG_KEYS = Set.of(
        "delimiter",
        "mode",
        "quote",
        "escape",
        "comment",
        "null_value",
        "encoding",
        "datetime_format",
        "max_field_size",
        "multi_value_syntax",
        "header_row",
        "column_prefix",
        "trim_spaces",
        "schema_sample_size",
        "skip_rows",
        "schema_max_fields",
        "multiline_fields",
        "pad_short_rows"
    );

    /**
     * Node-level toggle for the direct-to-block CSV/TSV read path. When enabled (default), eligible
     * reads (plain unquoted, or RFC 4180 quoted with or without backslash escapes) parse logical
     * records straight into typed {@code Block} builders, skipping the Jackson tokenizer and its
     * per-cell {@code String} allocation. Disabling it forces every read back onto the Jackson bulk
     * path, which is byte-for-byte equivalent: a safety valve if the direct path is ever suspected of
     * a parity regression.
     */
    public static final Setting<Boolean> CSV_DIRECT_BLOCK_ENABLED = Setting.boolSetting(
        "esql.external.csv.direct_block.enabled",
        true,
        Setting.Property.NodeScope
    );

    /**
     * Node-level toggle for finding CSV/TSV records on the raw bytes. When enabled (default), a direct-to-block read
     * that starts on a record decodes only the fields the query keeps. Disabling it puts every such read back on the
     * decoding record reader, which returns the same rows: a safety valve if the byte scan is ever suspected of a
     * parity regression, short of giving up the direct-to-block path with {@link #CSV_DIRECT_BLOCK_ENABLED}.
     */
    public static final Setting<Boolean> CSV_BYTE_SCAN_ENABLED = Setting.boolSetting(
        "esql.external.csv.byte_scan.enabled",
        true,
        Setting.Property.NodeScope
    );

    @Override
    public Set<FormatSpec> formatSpecs() {
        return Set.of(
            new FormatSpec(
                "csv",
                Set.of(".csv"),
                FORMAT_CONFIG_KEYS,
                config -> CsvFormatReader.validateConfig(config, CsvFormatOptions.DEFAULT)
            ),
            new FormatSpec(
                "tsv",
                Set.of(".tsv"),
                FORMAT_CONFIG_KEYS,
                config -> CsvFormatReader.validateConfig(config, CsvFormatOptions.TSV)
            )
        );
    }

    /**
     * The CSV read path only exists for external data sources, so this knob follows the federation feature: an
     * operator who unregistered the feature does not accept configuration for it, and a node whose
     * {@code elasticsearch.yml} carries the key fails to start with the standard {@code unknown setting} error.
     */
    @Override
    public List<Setting<?>> getSettings() {
        return Federation.isRegistered() ? List.of(CSV_DIRECT_BLOCK_ENABLED, CSV_BYTE_SCAN_ENABLED) : List.of();
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(
            "csv",
            (s, blockFactory) -> new CsvFormatReader(blockFactory, "csv", List.of(".csv")).withDirectBlockEnabled(
                CSV_DIRECT_BLOCK_ENABLED.get(s)
            ).withByteScanEnabled(CSV_BYTE_SCAN_ENABLED.get(s)).withSchemaMaxFields(ExternalSourceSettings.SCHEMA_MAX_FIELDS.get(s)),
            "tsv",
            (s, blockFactory) -> new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv")).withDirectBlockEnabled(
                CSV_DIRECT_BLOCK_ENABLED.get(s)
            ).withByteScanEnabled(CSV_BYTE_SCAN_ENABLED.get(s)).withSchemaMaxFields(ExternalSourceSettings.SCHEMA_MAX_FIELDS.get(s))
        );
    }

    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        // One entry serves both csv and tsv — the format (csv/tsv) is carried in CsvReaderStatus.format().
        return formatReaderProfileVariants().stream().map(ProfileSchema.Variant::namedWriteableEntry).toList();
    }

    @Override
    public List<ProfileSchema.Variant<FormatReaderStatus>> formatReaderProfileVariants() {
        return List.of(ProfileSchema.Variant.fromEntry(FormatReaderStatus.class, CsvReaderStatus.ENTRY, CsvReaderStatus.PROFILE_SCHEMA));
    }
}
