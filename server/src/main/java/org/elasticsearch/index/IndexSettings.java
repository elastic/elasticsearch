/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.util.Strings;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.search.uhighlight.UnifiedHighlighter;
import org.elasticsearch.Build;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.settings.AbstractScopedSettings;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.CachedSupplier;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.codec.bloomfilter.SyntheticIdBloomFilterSettings;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.RootObjectMapper;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.IndicesRequestCache;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.node.Node;

import java.time.Instant;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_VERSION_CREATED;
import static org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING;
import static org.elasticsearch.index.engine.EngineConfig.INDEX_CODEC_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_DIMENSION_FIELDS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_FIELD_NAME_LENGTH_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LENGTH_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_NESTED_DOCS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_NESTED_PARENTS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING;

/**
 * This class encapsulates all index level settings and handles settings updates.
 * It's created per index and available to all index level classes and allows them to retrieve
 * the latest updated settings instance. Classes that need to listen to settings updates can register
 * a settings consumer at index creation via {@link IndexModule#addSettingsUpdateConsumer(Setting, Consumer)} that will
 * be called for each settings update.
 */
public final class IndexSettings {
    public static final Setting<List<String>> DEFAULT_FIELD_SETTING = Setting.stringListSetting(
        "index.query.default_field",
        Collections.singletonList("*"),
        Property.IndexScope,
        Property.Dynamic,
        Property.ServerlessPublic
    );
    public static final Setting<Boolean> QUERY_STRING_LENIENT_SETTING = Setting.boolSetting(
        "index.query_string.lenient",
        false,
        Property.IndexScope,
        Property.ServerlessPublic
    );
    public static final Setting<Boolean> QUERY_STRING_ANALYZE_WILDCARD = Setting.boolSetting(
        "indices.query.query_string.analyze_wildcard",
        false,
        Property.NodeScope
    );
    public static final Setting<Boolean> QUERY_STRING_ALLOW_LEADING_WILDCARD = Setting.boolSetting(
        "indices.query.query_string.allowLeadingWildcard",
        true,
        Property.NodeScope
    );
    public static final Setting<Boolean> ALLOW_UNMAPPED = Setting.boolSetting(
        "index.query.parse.allow_unmapped_fields",
        true,
        Property.IndexScope
    );
    public static final Setting<TimeValue> INDEX_TRANSLOG_SYNC_INTERVAL_SETTING = Setting.timeSetting(
        "index.translog.sync_interval",
        TimeValue.timeValueSeconds(5),
        TimeValue.timeValueMillis(100),
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<TimeValue> INDEX_SEARCH_IDLE_AFTER = Setting.timeSetting(
        "index.search.idle.after",
        TimeValue.timeValueSeconds(30),
        TimeValue.timeValueMinutes(0),
        Property.IndexScope,
        Property.Dynamic
    );
    public static final Setting<Translog.Durability> INDEX_TRANSLOG_DURABILITY_SETTING = Setting.enumSetting(
        Translog.Durability.class,
        "index.translog.durability",
        Translog.Durability.REQUEST,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<Boolean> INDEX_WARMER_ENABLED_SETTING = Setting.boolSetting(
        "index.warmer.enabled",
        true,
        Property.Dynamic,
        Property.IndexScope
    );
    public static final Setting<String> INDEX_CHECK_ON_STARTUP = new Setting<>("index.shard.check_on_startup", "false", (s) -> {
        return switch (s) {
            case "false", "true", "checksum" -> s;
            default -> throw new IllegalArgumentException(
                "unknown value for [index.shard.check_on_startup] must be one of " + "[true, false, checksum] but was: " + s
            );
        };
    }, Property.IndexScope);

    /**
     * Index setting describing the maximum value of from + size on a query.
     * The Default maximum value of from + size on a query is 10,000. This was chosen as
     * a conservative default as it is sure to not cause trouble. Users can
     * certainly profile their cluster and decide to set it to 100,000
     * safely. 1,000,000 is probably way to high for any cluster to set
     * safely.
     */
    public static final Setting<Integer> MAX_RESULT_WINDOW_SETTING = Setting.intSetting(
        "index.max_result_window",
        10000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing the maximum value of from + size on an individual inner hit definition or
     * top hits aggregation. The default maximum of 100 is defensive for the reason that the number of inner hit responses
     * and number of top hits buckets returned is unbounded. Profile your cluster when increasing this setting.
     */
    public static final Setting<Integer> MAX_INNER_RESULT_WINDOW_SETTING = Setting.intSetting(
        "index.max_inner_result_window",
        100,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing the maximum value of allowed `script_fields`that can be retrieved
     * per search request. The default maximum of 32 is defensive for the reason that retrieving
     * script fields is a costly operation.
     */
    public static final Setting<Integer> MAX_SCRIPT_FIELDS_SETTING = Setting.intSetting(
        "index.max_script_fields",
        32,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * A setting describing the maximum number of tokens that can be
     * produced using _analyze API. The default maximum of 10000 is defensive
     * to prevent generating too many token objects.
     */
    public static final Setting<Integer> MAX_TOKEN_COUNT_SETTING = Setting.intSetting(
        "index.analyze.max_token_count",
        10000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The maximum number of characters a single {@code _analyze} request may produce while applying character
     * filters. A character-filter chain (each filter's output feeds the next) can expand its input far beyond the
     * original text; this setting bounds that expansion and rejects the request once the limit is exceeded. The
     * default of 1M is well above any realistic analysis input.
     */
    public static final Setting<Integer> MAX_ANALYZE_CHAR_COUNT_SETTING = Setting.intSetting(
        "index.analyze.max_char_count",
        1000000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * A setting describing the maximum number of characters that will be analyzed for a highlight request.
     * This setting is only applicable when highlighting is requested on a text that was indexed without
     * offsets or term vectors.
     * The default maximum of 1M characters is defensive as for highlighting larger texts,
     * indexing with offsets or term vectors is recommended.
     */
    public static final Setting<Integer> MAX_ANALYZED_OFFSET_SETTING = Setting.intSetting(
        "index.highlight.max_analyzed_offset",
        1000000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * A setting describing the maximum number of fragments a highlight request may ask for. Highlighters size their
     * internal structures according to the requested number of fragments, so an unbounded value lets a single request
     * allocate enough memory to destabilize the node. The default of 10000 fragments is well above what is useful for
     * presenting results to a user, while remaining cheap to allocate.
     */
    public static final Setting<Integer> MAX_NUMBER_OF_FRAGMENTS_SETTING = Setting.intSetting(
        "index.highlight.max_number_of_fragments",
        10000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting to enable/disable the {@link UnifiedHighlighter.HighlightFlag#WEIGHT_MATCHES}
     * mode of the unified highlighter.
     */
    public static final Setting<Boolean> WEIGHT_MATCHES_MODE_ENABLED_SETTING = Setting.boolSetting(
        "index.highlight.weight_matches_mode.enabled",
        true,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing the maximum number of terms that can be used in Terms Query.
     * The default maximum of 65536 terms is defensive, as extra processing and memory is involved
     * for each additional term, and a large number of terms degrade the cluster performance.
     */
    public static final Setting<Integer> MAX_TERMS_COUNT_SETTING = Setting.intSetting(
        "index.max_terms_count",
        65536,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing for NGramTokenizer and NGramTokenFilter
     * the maximum difference between
     * max_gram (maximum length of characters in a gram) and
     * min_gram (minimum length of characters in a gram).
     * The default value is 1 as this is default difference in NGramTokenizer,
     * and is defensive as it prevents generating too many index terms.
     */
    public static final Setting<Integer> MAX_NGRAM_DIFF_SETTING = Setting.intSetting(
        "index.max_ngram_diff",
        1,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing for ShingleTokenFilter
     * the maximum difference between
     * max_shingle_size and min_shingle_size.
     * The default value is 3 is defensive as it prevents generating too many tokens.
     */
    public static final Setting<Integer> MAX_SHINGLE_DIFF_SETTING = Setting.intSetting(
        "index.max_shingle_diff",
        3,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing the maximum value of allowed `docvalue_fields`that can be retrieved
     * per search request. The default maximum of 100 is defensive for the reason that retrieving
     * doc values might incur a per-field per-document seek.
     */
    public static final Setting<Integer> MAX_DOCVALUE_FIELDS_SEARCH_SETTING = Setting.intSetting(
        "index.max_docvalue_fields_search",
        100,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting describing the maximum size of the rescore window. Defaults to {@link #MAX_RESULT_WINDOW_SETTING}
     * because they both do the same thing: control the size of the heap of hits.
     */
    public static final Setting<Integer> MAX_RESCORE_WINDOW_SETTING = Setting.intSetting(
        "index.max_rescore_window",
        MAX_RESULT_WINDOW_SETTING,
        1,
        Property.Dynamic,
        Property.IndexScope
    );
    /**
     * Only intended for stateless.
     */
    public static final Setting<Boolean> INDEX_FAST_REFRESH_SETTING = Setting.boolSetting(
        "index.fast_refresh",
        false,
        Property.Final,
        Property.IndexScope
    );

    public static final TimeValue DEFAULT_REFRESH_INTERVAL = new TimeValue(1, TimeUnit.SECONDS);
    public static final Setting<TimeValue> NODE_DEFAULT_REFRESH_INTERVAL_SETTING = Setting.timeSetting(
        "node._internal.default_refresh_interval",
        DEFAULT_REFRESH_INTERVAL,
        TimeValue.MINUS_ONE,
        Property.NodeScope
    ); // TODO: remove setting
    public static TimeValue STATELESS_DEFAULT_REFRESH_INTERVAL = TimeValue.timeValueSeconds(5); // TODO: this value is still not final
    public static TimeValue STATELESS_MIN_NON_FAST_REFRESH_INTERVAL = TimeValue.timeValueSeconds(5);
    public static final Setting<TimeValue> INDEX_REFRESH_INTERVAL_SETTING = Setting.timeSetting("index.refresh_interval", (settings) -> {
        if (EXISTING_SHARDS_ALLOCATOR_SETTING.get(settings).equals("stateless") && INDEX_FAST_REFRESH_SETTING.get(settings) == false) {
            return STATELESS_DEFAULT_REFRESH_INTERVAL;
        }
        return DEFAULT_REFRESH_INTERVAL;
    }, new RefreshIntervalValidator(), Property.Dynamic, Property.IndexScope, Property.ServerlessPublic);

    static class RefreshIntervalValidator implements Setting.Validator<TimeValue> {

        static final String STATELESS_ALLOW_INDEX_REFRESH_INTERVAL_OVERRIDE = "es.stateless.allow.index.refresh_interval.override";
        private static final boolean IS_OVERRIDE_ALLOWED = Booleans.parseBoolean(
            System.getProperty(STATELESS_ALLOW_INDEX_REFRESH_INTERVAL_OVERRIDE, "false")
        );

        @Override
        public void validate(TimeValue value) {}

        @Override
        public void validate(final TimeValue value, final Map<Setting<?>, Object> settings) {
            final String existingShardsAllocator = (String) settings.get(EXISTING_SHARDS_ALLOCATOR_SETTING);
            final Boolean fastRefresh = (Boolean) settings.get(INDEX_FAST_REFRESH_SETTING);
            final IndexVersion indexVersion = (IndexVersion) settings.get(SETTING_INDEX_VERSION_CREATED);

            if (existingShardsAllocator.equals("stateless")
                && fastRefresh == false
                && value.compareTo(TimeValue.ZERO) > 0
                && value.compareTo(STATELESS_MIN_NON_FAST_REFRESH_INTERVAL) < 0
                && indexVersion.after(IndexVersions.V_8_10_0)) {

                if (IS_OVERRIDE_ALLOWED == false) {
                    throw new IllegalArgumentException(
                        "index setting ["
                            + IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey()
                            + "="
                            + value
                            + "] should be either "
                            + TimeValue.MINUS_ONE
                            + " or equal to or greater than "
                            + STATELESS_MIN_NON_FAST_REFRESH_INTERVAL
                    );
                }
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            return REFRESH_INTERVAL_VALIDATOR_SETTINGS_LIST.iterator();
        }
    }

    private static final List<Setting<?>> REFRESH_INTERVAL_VALIDATOR_SETTINGS_LIST = List.of(
        EXISTING_SHARDS_ALLOCATOR_SETTING,
        INDEX_FAST_REFRESH_SETTING,
        SETTING_INDEX_VERSION_CREATED
    );

    public static final Setting<ByteSizeValue> INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING = Setting.byteSizeSetting(
        "index.translog.flush_threshold_size",
        /*
         * Prevent the translog from growing over 10GB or 20% of the recommended shard size of 50GB. This helps bound the maximum disk usage
         * overhead of translogs.
         */
        ByteSizeValue.of(10, ByteSizeUnit.GB),
        /*
         * An empty translog occupies 55 bytes on disk. If the flush threshold is below this, the flush thread
         * can get stuck in an infinite loop as the shouldPeriodicallyFlush can still be true after flushing.
         * However, small thresholds are useful for testing so we do not add a large lower bound here.
         */
        ByteSizeValue.ofBytes(Translog.DEFAULT_HEADER_SIZE_IN_BYTES + 1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.Dynamic,
        Property.IndexScope
    );

    public static final Setting<TimeValue> INDEX_TRANSLOG_FLUSH_THRESHOLD_AGE_SETTING = Setting.timeSetting(
        "index.translog.flush_threshold_age",
        /*
         * Flush at least every minute by default. This gives a first order approximation of the maximum time it takes to replay translogs
         * of about one minute as well. In practice, this is not exactly true since replaying translogs is not as concurrent as indexing,
         * especially as Elasticsearch bounds the maximum number of concurrent replays of translogs, but it should still be a good enough
         * approximation.
         */
        new TimeValue(1, TimeUnit.MINUTES),
        new TimeValue(1, TimeUnit.SECONDS),
        new TimeValue(1, TimeUnit.HOURS),
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The minimum size of a merge that triggers a flush in order to free resources
     */
    public static final Setting<ByteSizeValue> INDEX_FLUSH_AFTER_MERGE_THRESHOLD_SIZE_SETTING = Setting.byteSizeSetting(
        "index.flush_after_merge",
        ByteSizeValue.of(512, ByteSizeUnit.MB),
        ByteSizeValue.ZERO, // always flush after merge
        ByteSizeValue.ofBytes(Long.MAX_VALUE), // never flush after merge
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The maximum size of a translog generation. This is independent of the maximum size of
     * translog operations that have not been flushed.
     */
    public static final Setting<ByteSizeValue> INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING = Setting.byteSizeSetting(
        "index.translog.generation_threshold_size",
        ByteSizeValue.of(64, ByteSizeUnit.MB),
        /*
         * An empty translog occupies 55 bytes on disk. If the generation threshold is
         * below this, the flush thread can get stuck in an infinite loop repeatedly
         * rolling the generation as every new generation will already exceed the
         * generation threshold. However, small thresholds are useful for testing so we
         * do not add a large lower bound here.
         */
        ByteSizeValue.ofBytes(Translog.DEFAULT_HEADER_SIZE_IN_BYTES + 1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Index setting to enable / disable deletes garbage collection.
     * This setting is realtime updateable
     */
    public static final TimeValue DEFAULT_GC_DELETES = TimeValue.timeValueSeconds(60);
    public static final Setting<TimeValue> INDEX_GC_DELETES_SETTING = Setting.timeSetting(
        "index.gc_deletes",
        DEFAULT_GC_DELETES,
        new TimeValue(-1, TimeUnit.MILLISECONDS),
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Specifies if the index should use soft-delete instead of hard-delete for update/delete operations.
     * Soft-deletes is enabled by default for 7.0 indices and mandatory for 8.0 indices.
     */
    public static final Setting<Boolean> INDEX_SOFT_DELETES_SETTING = Setting.boolSetting(
        "index.soft_deletes.enabled",
        true,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Controls how many soft-deleted documents will be kept around before being merged away. Keeping more deleted
     * documents increases the chance of operation-based recoveries and allows querying a longer history of documents.
     * If soft-deletes is enabled, an engine by default will retain all operations up to the global checkpoint.
     **/
    public static final Setting<Long> INDEX_SOFT_DELETES_RETENTION_OPERATIONS_SETTING = Setting.longSetting(
        "index.soft_deletes.retention.operations",
        0,
        0,
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Controls how long translog files that are no longer needed for persistence reasons
     * will be kept around before being deleted. Keeping more files is useful to increase
     * the chance of ops based recoveries for indices with soft-deletes disabled.
     * TODO: Remove this setting in 9.0.
     **/
    public static final Setting<TimeValue> INDEX_TRANSLOG_RETENTION_AGE_SETTING = Setting.timeSetting(
        "index.translog.retention.age",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Controls how many translog files that are no longer needed for persistence reasons
     * will be kept around before being deleted. Keeping more files is useful to increase
     * the chance of ops based recoveries for indices with soft-deletes disabled.
     * TODO: Remove this setting in 9.0.
     **/
    public static final Setting<ByteSizeValue> INDEX_TRANSLOG_RETENTION_SIZE_SETTING = Setting.byteSizeSetting(
        "index.translog.retention.size",
        settings -> "-1",
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Controls the maximum length of time since a retention lease is created or renewed before it is considered expired.
     */
    public static final Setting<TimeValue> INDEX_SOFT_DELETES_RETENTION_LEASE_PERIOD_SETTING = Setting.timeSetting(
        "index.soft_deletes.retention_lease.period",
        TimeValue.timeValueHours(12),
        TimeValue.ZERO,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The maximum number of refresh listeners allows on this shard.
     */
    public static final Setting<Integer> MAX_REFRESH_LISTENERS_PER_SHARD = Setting.intSetting(
        "index.max_refresh_listeners",
        1000,
        0,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The maximum number of slices allowed in a scroll request
     */
    public static final Setting<Integer> MAX_SLICES_PER_SCROLL = Setting.intSetting(
        "index.max_slices_per_scroll",
        1024,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * The maximum length of regex string allowed in a regexp query.
     */
    public static final Setting<Integer> MAX_REGEX_LENGTH_SETTING = Setting.intSetting(
        "index.max_regex_length",
        1000,
        1,
        Property.Dynamic,
        Property.IndexScope
    );

    public static final Setting<String> DEFAULT_PIPELINE = Setting.simpleString(
        "index.default_pipeline",
        IngestService.NOOP_PIPELINE_NAME,
        Property.Dynamic,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    public static final Setting<String> FINAL_PIPELINE = Setting.simpleString(
        "index.final_pipeline",
        IngestService.NOOP_PIPELINE_NAME,
        Property.Dynamic,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    /**
     * Determines a balance between file-based and operations-based peer recoveries. The number of operations that will be used in an
     * operations-based peer recovery is limited to this proportion of the total number of documents in the shard (including deleted
     * documents) on the grounds that a file-based peer recovery may copy all of the documents in the shard over to the new peer, but is
     * significantly faster than replaying the missing operations on the peer, so once a peer falls far enough behind the primary it makes
     * more sense to copy all the data over again instead of replaying history.
     *
     * Defaults to retaining history for up to 10% of the documents in the shard. This can only be changed in tests, since this setting is
     * intentionally unregistered.
     */
    public static final Setting<Double> FILE_BASED_RECOVERY_THRESHOLD_SETTING = Setting.doubleSetting(
        "index.recovery.file_based_threshold",
        0.1d,
        0.0d,
        Setting.Property.IndexScope
    );

    /**
     * This index setting is intentionally undocumented and should be used as an escape hatch to disable BloomFilter of the
     * _id field of non-data-stream indices, which is enabled by default. Unless
     * {@link #BLOOM_FILTER_ID_FIELD_WITH_DATA_STREAM_TIMESTAMP_ENABLED_SETTING_NAME} or the {@code bloom_filter} mapping parameter
     * of the _id field is enabled, this setting doesn't affect data-stream indices. Note that {@code false} always disables the
     * BloomFilter, also if the {@code bloom_filter} mapping parameter is {@code true}.
     */
    public static final Setting<Boolean> BLOOM_FILTER_ID_FIELD_ENABLED_SETTING = Setting.boolSetting(
        "index.bloom_filter_for_id_field.enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.IndexScope,
        Property.DeprecatedWarning
    );

    /**
     * Name of the internal node setting that extends the BloomFilter of the _id field to non time series indices whose mapping
     * enables the data stream timestamp field, i.e. data stream backing indices and any index mapped like one. Such indices are
     * assumed to be append-only, which is not the case when clients provide explicit ids, as every write then needs a version
     * lookup in all the segments of the shard. The setting is only registered, and enabled, by the stateless plugin, so any other
     * node rejects it as unknown; {@link #BLOOM_FILTER_ID_FIELD_ENABLED_SETTING} can still disable it per index. The
     * {@code bloom_filter} mapping parameter of the _id field overrides this default per index, but not
     * {@link #BLOOM_FILTER_ID_FIELD_ENABLED_SETTING}.
     */
    public static final String BLOOM_FILTER_ID_FIELD_WITH_DATA_STREAM_TIMESTAMP_ENABLED_SETTING_NAME =
        "node._internal.bloom_filter_for_id_field.data_stream_timestamp.enabled";

    public static boolean isBloomFilterIdFieldWithDataStreamTimestampEnabled(Settings nodeSettings) {
        return nodeSettings.getAsBoolean(BLOOM_FILTER_ID_FIELD_WITH_DATA_STREAM_TIMESTAMP_ENABLED_SETTING_NAME, false);
    }

    /**
     * Name of the internal node setting that makes {@code index.mapping.combine_dynamic_updates} default to {@code true} for indices
     * that do not set it explicitly. The setting is only registered, and enabled, by the stateless plugin, so any other node rejects
     * it as unknown.
     */
    public static final String COMBINE_DYNAMIC_MAPPING_UPDATES_BY_DEFAULT_SETTING_NAME =
        "node._internal.combine_dynamic_mapping_updates.enabled";

    public static boolean isCombineDynamicMappingUpdatesEnabledByDefault(Settings nodeSettings) {
        return nodeSettings.getAsBoolean(COMBINE_DYNAMIC_MAPPING_UPDATES_BY_DEFAULT_SETTING_NAME, false);
    }

    public static final String LIFECYCLE_ORIGINATION_DATE = "index.lifecycle.origination_date";
    public static final Setting<Long> LIFECYCLE_ORIGINATION_DATE_SETTING = Setting.longSetting(
        LIFECYCLE_ORIGINATION_DATE,
        -1,
        -1,
        Property.Dynamic,
        Property.IndexScope,
        Property.ServerlessPublic
    );
    public static final String LIFECYCLE_PARSE_ORIGINATION_DATE = "index.lifecycle.parse_origination_date";
    public static final Setting<Boolean> LIFECYCLE_PARSE_ORIGINATION_DATE_SETTING = Setting.boolSetting(
        LIFECYCLE_PARSE_ORIGINATION_DATE,
        false,
        Property.Dynamic,
        Property.IndexScope
    );

    public static final String PREFER_ILM = "index.lifecycle.prefer_ilm";
    public static final Setting<Boolean> PREFER_ILM_SETTING = Setting.boolSetting(PREFER_ILM, true, Property.Dynamic, Property.IndexScope);

    /**
     * in time series mode, the start time of the index, timestamp must larger than start_time
     */
    public static final Setting<Instant> TIME_SERIES_START_TIME = Setting.dateSetting(
        "index.time_series.start_time",
        Instant.ofEpochMilli(DateUtils.MAX_MILLIS_BEFORE_MINUS_9999),
        v -> {},
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    /**
     * in time series mode, the end time of the index, timestamp must smaller than start_time
     */
    public static final Setting<Instant> TIME_SERIES_END_TIME = Setting.dateSetting(
        "index.time_series.end_time",
        Instant.ofEpochMilli(DateUtils.MAX_MILLIS_BEFORE_9999),
        new Setting.Validator<>() {
            @Override
            public void validate(Instant value) {}

            @Override
            public void validate(Instant value, Map<Setting<?>, Object> settings) {
                Instant startTime = (Instant) settings.get(TIME_SERIES_START_TIME);
                if (startTime.toEpochMilli() > value.toEpochMilli()) {
                    throw new IllegalArgumentException("index.time_series.end_time must be larger than index.time_series.start_time");
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                List<Setting<?>> settings = List.of(TIME_SERIES_START_TIME);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Dynamic,
        Property.ServerlessPublic
    );

    /**
     * Defines the name of the field storing the metric temporality.
     * The corresponding field must be a keyword field (or keyword-like, e.g. constant_keyword).
     * It should only store two values: either {@code delta} or {@code cumulative}.
     * <br>
     * The value of this field will then define how counters and histograms in the same document are interpreted.
     * Note that if the temporality is not provided in an index (or in a document,({@code null} value)),
     * ES|QL will assume a default, backwards compatible temporality: cumulative for counters and delta for histograms.
     */
    public static final Setting<String> TIME_SERIES_TEMPORALITY_FIELD = Setting.simpleString(
        "index.time_series.temporality_field",
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    // TODO: deprecate this setting as this was designed as an opt-out and name of the setting is tied actual name of the codec:
    public static final Setting<Boolean> TIME_SERIES_ES87TSDB_CODEC_ENABLED_SETTING = Setting.boolSetting(
        "index.time_series.es87tsdb_codec.enabled",
        true,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Former per-index opt-in for batch indexing of time series indices.
     *
     * @deprecated use {@link #BATCH_INDEXING}. This setting is only kept registered as a fallback for {@link #BATCH_INDEXING}'s default
     * of time series indices, and only read when the {@code tsdb_batch_indexing} feature flag is enabled.
     */
    @Deprecated
    public static final Setting<Boolean> TIME_SERIES_BATCH_INDEXING = Setting.boolSetting(
        "index.time_series.batch_indexing",
        false,
        Property.Final,
        Property.IndexScope,
        Property.DeprecatedWarning
    );

    /**
     * Patterns of the dimensions that are hashed into the second and third bytes of the tsid of time series indices created on or
     * after {@link IndexVersions#TSID_PREFIXED_DIMENSIONS_HASH}: full dimension paths, or wildcard patterns like those of
     * {@link IndexMetadata#INDEX_ROUTING_PATH}, e.g. {@code resource.attributes.*} for OTel metrics and
     * {@code labels.job,labels.instance} for Prometheus metrics. Since the tsid is the primary index sort key and its first byte is
     * derived from the metric name, this clusters the time series of one metric by the resource or target they come from. Empty by
     * default, which keeps those bytes from the hash over all dimensions; the OTel and Prometheus index templates set it. Final
     * because changing it would change the tsids of existing time series. See {@link org.elasticsearch.cluster.routing.TsidBuilder}.
     */
    public static final Setting<List<String>> TIME_SERIES_TSID_PREFIXED_DIMENSIONS = Setting.stringListSetting(
        "index.time_series.tsid_prefixed_dimensions",
        patterns -> {
            for (String pattern : patterns) {
                if (pattern.isBlank()) {
                    throw new IllegalArgumentException("[index.time_series.tsid_prefixed_dimensions] must not contain empty patterns");
                }
            }
        },
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    /**
     * Returns <code>true</code> if TSDB encoding is enabled. The default is <code>true</code>
     */
    public boolean isES87TSDBCodecEnabled() {
        return es87TSDBCodecEnabled;
    }

    /**
     * Returns {@code true} if a batch of documents can be indexed into this index through the batch path, see
     * {@link #isBatchIndexingSupported(Settings)}. Always {@code false} when the {@code batch_indexing} feature flag is off.
     */
    public boolean isBatchIndexingSupported() {
        return batchIndexingSupported;
    }

    public static final Setting<Boolean> LOGSDB_ROUTE_ON_SORT_FIELDS = Setting.boolSetting(
        "index.logsdb.route_on_sort_fields",
        false,
        Property.IndexScope,
        Property.Final
    );

    public static final Setting<Boolean> LOGSDB_ADD_HOST_NAME_FIELD = Setting.boolSetting(
        "index.logsdb.add_host_name_field",
        false,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Final
    );

    public static final Setting<Boolean> LOGSDB_SORT_ON_HOST_NAME = Setting.boolSetting(
        "index.logsdb.sort_on_host_name",
        false,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Final
    );

    public static final Setting<Boolean> LOGSDB_SORT_ON_MESSAGE_TEMPLATE = Setting.boolSetting(
        "index.logsdb.sort_on_message_template",
        false,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Final
    );

    /**
     * Enables slice semantics for the index. When enabled, APIs accept {@code slice} and treat it as routing.
     */
    public static final Setting<Boolean> SLICE_ENABLED = Setting.boolSetting("index.slice.enabled", false, new Setting.Validator<>() {
        @Override
        public void validate(Boolean enabled) {
            if (enabled && SliceIndexing.SLICE_FEATURE_FLAG.isEnabled() == false) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "unknown setting [%s] please check that any required plugins are installed, "
                            + "or check the breaking changes documentation for removed settings",
                        SLICE_ENABLED.getKey()
                    )
                );
            }
        }

        @Override
        public void validate(Boolean enabled, Map<Setting<?>, Object> settings) {
            if (enabled) {
                var indexMode = (IndexMode) settings.get(MODE);
                if (IndexMode.isTsdb(indexMode)) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] cannot be used with [%s=%s].",
                            SLICE_ENABLED.getKey(),
                            MODE.getKey(),
                            indexMode.getName()
                        )
                    );
                }
            }
        }
    }, Property.IndexScope, Property.Final, Property.ServerlessPublic);

    /**
    * The {@link IndexMode "mode"} of the index.
    */
    public static final Setting<IndexMode> MODE = Setting.enumSetting(
        IndexMode.class,
        "index.mode",
        IndexMode.STANDARD,
        new Setting.Validator<>() {
            @Override
            public void validate(IndexMode value) {}

            @Override
            public void validate(IndexMode value, Map<Setting<?>, Object> settings) {
                value.validateWithOtherSettings(settings);
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return IndexMode.VALIDATE_WITH_SETTINGS.iterator();
            }
        },
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    public static final Setting<Boolean> SYNTHETIC_ID = Setting.boolSetting("index.mapping.synthetic_id", settings -> {
        IndexVersion indexVersion = SETTING_INDEX_VERSION_CREATED.get(settings);
        boolean isTimeSeries = MODE.get(settings).isTsdb();
        boolean isValidCodec = isValidCodecForSyntheticId(INDEX_CODEC_SETTING.get(settings), indexVersion);
        boolean onByDefault = indexVersion.onOrAfter(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_DEFAULT_PROD);
        return isTimeSeries && isValidCodec && onByDefault ? Boolean.TRUE.toString() : Boolean.FALSE.toString();
    }, new Setting.Validator<>() {
        @Override
        public void validate(Boolean enabled) {}

        @Override
        public void validate(Boolean enabled, Map<Setting<?>, Object> settings) {
            if (enabled) {
                // Verify if index mode is TIME_SERIES
                var indexMode = (IndexMode) settings.get(MODE);
                if (indexMode.isTsdb() == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is set to [%s]. Current mode: [%s].",
                            SYNTHETIC_ID.getKey(),
                            MODE.getKey(),
                            IndexMode.TIME_SERIES.name(),
                            indexMode.name()
                        )
                    );
                }

                var indexVersion = (IndexVersion) settings.get(SETTING_INDEX_VERSION_CREATED);

                var codecName = (String) settings.get(INDEX_CODEC_SETTING);
                boolean isValidCodec = isValidCodecForSyntheticId(codecName, indexVersion);
                if (!isValidCodec) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is set to [%s] or [%s]. Current mode: [%s].",
                            SYNTHETIC_ID.getKey(),
                            INDEX_CODEC_SETTING.getKey(),
                            CodecService.DEFAULT_CODEC,
                            CodecService.BEST_COMPRESSION_CODEC,
                            codecName
                        )
                    );
                }

                if (indexVersion.onOrAfter(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_94) == false
                    && indexVersion.equals(IndexVersions.ZERO) == false) {
                    // We validate settings in different places before a real indexVersion has been assigned or
                    // is missing for other reasons. In those cases IndexVersion.ZERO is used as fallback value,
                    // and we don't want to fail those validations. At index creation time we _will_ validate with
                    // the creation version.
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted for indexVersion [%s] or later. Current indexVersion: [%s].",
                            SYNTHETIC_ID.getKey(),
                            IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_94,
                            indexVersion
                        )
                    );
                }
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            List<Setting<?>> list = List.of(MODE, INDEX_CODEC_SETTING, SETTING_INDEX_VERSION_CREATED);
            return list.iterator();
        }
    }, Property.IndexScope, Property.Final);

    public static boolean isValidCodecForSyntheticId(String codecName, IndexVersion indexVersion) {
        // ZERO will be used as index version if it has not yet been decided.
        // It's ok to be lenient in this case because we will validate the
        // final version-codec combination before index is created.
        return codecName.equalsIgnoreCase(CodecService.DEFAULT_CODEC)
            || (codecName.equalsIgnoreCase(CodecService.BEST_COMPRESSION_CODEC)
                && (indexVersion.onOrAfter(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_BEST_COMPRESSION)
                    || indexVersion.equals(IndexVersions.ZERO)));
    }

    public static final Setting<Boolean> USE_DOC_VALUES_SKIPPER = Setting.boolSetting("index.mapping.use_doc_values_skipper", s -> {
        IndexVersion iv = SETTING_INDEX_VERSION_CREATED.get(s);
        var indexMode = MODE.get(s);
        if (indexMode.isTsdb()) {
            return Boolean.toString(iv.onOrAfter(IndexVersions.STATELESS_SKIPPERS_ENABLED_FOR_TSDB));
        }
        if (indexMode == IndexMode.LOGSDB || indexMode.isStrictColumnar()) {
            return Boolean.toString(iv.onOrAfter(IndexVersions.SKIPPERS_ENABLED_BY_DEFAULT_IN_LOGSDB));
        }
        return "false";
    }, Property.IndexScope, Property.Final);

    /**
     * Whether a mapping this index has, or had, can keep a field it does not declare: see
     * {@link RootObjectMapper#canRetainUnmappedFields()}. It is set with the mapping that makes it true and never cleared, as
     * the documents indexed under that mapping stay. Only set on an index created on or after
     * {@link IndexVersions#TRACKS_UNMAPPED_FIELD_RETENTION}. It is left out of the settings an API returns, so that they
     * can be used to create another index.
     */
    public static final Setting<Boolean> RETAINS_UNMAPPED_FIELDS_SETTING = Setting.boolSetting(
        "index.mapping.retains_unmapped_fields",
        false,
        Property.IndexScope,
        Property.PrivateIndex,
        Property.Final,
        Property.Filtered
    );

    /**
     * Whether an index with these settings has, or had, a mapping that can keep a field it does not declare. Always
     * {@code true} for an index created before {@link IndexVersions#TRACKS_UNMAPPED_FIELD_RETENTION}, which does not record it.
     */
    public static boolean retainsUnmappedFields(IndexVersion indexVersionCreated, Settings settings) {
        return indexVersionCreated.before(IndexVersions.TRACKS_UNMAPPED_FIELD_RETENTION) || RETAINS_UNMAPPED_FIELDS_SETTING.get(settings);
    }

    public static final Setting<SourceFieldMapper.Mode> INDEX_MAPPER_SOURCE_MODE_SETTING = Setting.enumSetting(
        SourceFieldMapper.Mode.class,
        settings -> {
            final IndexMode indexMode = IndexSettings.MODE.get(settings);
            return indexMode.defaultSourceMode().name();
        },
        "index.mapping.source.mode",
        new Setting.Validator<SourceFieldMapper.Mode>() {
            @Override
            public void validate(SourceFieldMapper.Mode value) {}

            @Override
            public void validate(SourceFieldMapper.Mode value, Map<Setting<?>, Object> settings) {
                var indexMode = (IndexMode) settings.get(MODE);
                if (indexMode.supportedSourceModes().contains(value) == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "unsupported source mode [%s] for index mode [%s]; supported values: %s",
                            value,
                            indexMode,
                            indexMode.supportedSourceModes()
                        )
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(MODE).iterator();
            }
        },
        Setting.Property.Final,
        Setting.Property.IndexScope,
        Setting.Property.ServerlessPublic
    );

    public static final Setting<Boolean> RECOVERY_USE_SYNTHETIC_SOURCE_SETTING = Setting.boolSetting(
        "index.recovery.use_synthetic_source",
        settings -> {
            boolean isNewIndexVersion = SETTING_INDEX_VERSION_CREATED.get(settings)
                .onOrAfter(IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BY_DEFAULT);
            boolean isIndexVersionInBackportRange = SETTING_INDEX_VERSION_CREATED.get(settings)
                .between(IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BY_DEFAULT_BACKPORT, IndexVersions.UPGRADE_TO_LUCENE_10_0_0);

            boolean useSyntheticRecoverySource = isNewIndexVersion || isIndexVersionInBackportRange;

            var sourceMode = INDEX_MAPPER_SOURCE_MODE_SETTING.get(settings);
            boolean sourceModeDefault = sourceMode == SourceFieldMapper.Mode.SYNTHETIC
                || sourceMode == SourceFieldMapper.Mode.COLUMNAR_STORED;

            return String.valueOf(useSyntheticRecoverySource && sourceModeDefault);

        },
        new Setting.Validator<>() {
            @Override
            public void validate(Boolean value) {}

            @Override
            public void validate(Boolean enabled, Map<Setting<?>, Object> settings) {
                var indexMode = (IndexMode) settings.get(MODE);
                if (enabled == false) {
                    // columnar mode requires synthetic recovery source
                    if (indexMode.isStrictColumnar()) {
                        throw new IllegalArgumentException(
                            String.format(
                                Locale.ROOT,
                                "The setting [%s] must not be false when [%s] is set to [%s].",
                                RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(),
                                MODE.getKey(),
                                indexMode.name()
                            )
                        );
                    }

                    return;
                }

                // Verify if synthetic source is enabled on the index; fail if it is not
                if (indexMode.defaultSourceMode() != SourceFieldMapper.Mode.SYNTHETIC) {
                    var sourceMode = (SourceFieldMapper.Mode) settings.get(INDEX_MAPPER_SOURCE_MODE_SETTING);
                    if (sourceMode != SourceFieldMapper.Mode.SYNTHETIC) {
                        throw new IllegalArgumentException(
                            String.format(
                                Locale.ROOT,
                                "The setting [%s] is only permitted when [%s] is set to [%s]. Current mode: [%s].",
                                RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(),
                                INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(),
                                SourceFieldMapper.Mode.SYNTHETIC.name(),
                                sourceMode.name()
                            )
                        );
                    }
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                List<Setting<?>> res = List.of(INDEX_MAPPER_SOURCE_MODE_SETTING, MODE);
                return res.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    public static final Setting<Boolean> USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING = Setting.boolSetting(
        "index.use_time_series_doc_values_format",
        settings -> {
            if (settings == null) {
                return Boolean.FALSE.toString();
            }
            var indexMode = IndexSettings.MODE.get(settings);
            return Boolean.toString(indexMode.isColumnar());
        },
        Property.IndexScope,
        Property.Final
    );

    public static final Setting<Boolean> USE_TIME_SERIES_DOC_VALUES_FORMAT_LARGE_BLOCK_SIZE = Setting.boolSetting(
        "index.use_time_series_doc_values_format_large_block_size",
        settings -> {
            if (settings == null) {
                return Boolean.FALSE.toString();
            }
            var indexMode = IndexSettings.MODE.get(settings);
            return Boolean.toString(indexMode.isTsdb());
        },
        Property.IndexScope,
        Property.Final
    );

    public static final Setting<Boolean> USE_TIME_SERIES_DOC_VALUES_FORMAT_LARGE_BINARY_BLOCK_SIZE = Setting.boolSetting(
        "index.use_time_series_doc_values_format_large_binary_block_size",
        true,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Per-index switch for converting the XContent (e.g. JSON) items of a {@code _bulk} request into a batch on the coordinator.
     * It does not affect bulk requests that already carry pre-built batches, such as those of the OTLP endpoint:
     * those take the batch path on any index that {@link #isBatchIndexingSupported(Settings) supports} it.
     * Defaults to {@code true} for strictly columnar index modes. Time series indices default
     * to {@code true} when the {@code tsdb_batch_indexing} feature flag is enabled ({@link BatchIndexingEnabled#TSDB_FEATURE_FLAG}),
     * unless the deprecated {@link #TIME_SERIES_BATCH_INDEXING} is explicitly set, in which case they take its value. Time series
     * indices that route on {@link IndexMetadata#INDEX_ROUTING_PATH} rather than {@link IndexMetadata#INDEX_DIMENSIONS} default to
     * {@code false}, because the batch path can't build their {@code _tsid} (not yet implemented). Other index modes default to
     * {@code false}.
     * The setting is inert unless the cluster-level {@code indices.batch_indexing} kill switch and the feature flag are active.
     * It is always registered so that it is a known setting on every build, but it defaults to {@code false} and rejects an
     * explicit {@code true} when the feature flag is off.
     * <p>
     * Time series indices with {@link SourceFieldMapper.Mode#STORED stored} source don't support batch indexing: it rebuilds
     * {@code _source} from the batch schema, which reorders its keys, while stored source promises to return the original document.
     * The setting defaults to {@code false} for them, even when the deprecated setting is set, and an explicit {@code true} is
     * rejected. The synthetic source license fallback, which forces stored source after the fact, also turns an explicit
     * {@code true} off, so that it doesn't fail index creation.
     */
    public static final Setting<Boolean> BATCH_INDEXING = Setting.boolSetting("index.batch_indexing", settings -> {
        if (isBatchIndexingSupported(settings) == false) {
            return Boolean.FALSE.toString();
        }
        IndexMode mode = IndexSettings.MODE.get(settings);
        if (mode.isStrictColumnar()) {
            return Boolean.TRUE.toString();
        } else if (mode == IndexMode.TIME_SERIES) {
            return Boolean.toString(defaultBatchIndexingForTimeSeries(settings));
        }
        return Boolean.FALSE.toString();
    }, new Setting.Validator<>() {
        @Override
        public void validate(Boolean value) {
            if (value && BatchIndexingEnabled.FEATURE_FLAG.isEnabled() == false) {
                throw new IllegalArgumentException(
                    "[index.batch_indexing] can only be enabled when the batch_indexing feature flag is enabled"
                );
            }
        }

        @Override
        public void validate(Boolean value, Map<Setting<?>, Object> settings, boolean isPresent) {
            // the feature flag is checked by validate(value), which runs first
            if (value
                && isBatchIndexingSupported(
                    (IndexMode) settings.get(MODE),
                    (SourceFieldMapper.Mode) settings.get(INDEX_MAPPER_SOURCE_MODE_SETTING)
                ) == false) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "[%s] can't be enabled for [%s=%s] indices with [%s=%s]",
                        BATCH_INDEXING.getKey(),
                        MODE.getKey(),
                        IndexMode.TIME_SERIES.getName(),
                        INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(),
                        SourceFieldMapper.Mode.STORED.name().toLowerCase(Locale.ROOT)
                    )
                );
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            List<Setting<?>> settings = List.of(MODE, INDEX_MAPPER_SOURCE_MODE_SETTING);
            return settings.iterator();
        }
    }, Property.Final, Property.IndexScope);

    private static boolean defaultBatchIndexingForTimeSeries(Settings settings) {
        assert MODE.get(settings) == IndexMode.TIME_SERIES;
        if (BatchIndexingEnabled.TSDB_FEATURE_FLAG.isEnabled() == false) {
            return false;
        }
        if (TIME_SERIES_BATCH_INDEXING.exists(settings)) {
            return TIME_SERIES_BATCH_INDEXING.get(settings);
        }
        if (IndexMetadata.INDEX_DIMENSIONS.get(settings).isEmpty()) {
            // Routing based on routing_path instead of based on the _tsid is not supported yet
            // It doesn't cause failures, but always causes a fallback to sequential mode, costing performance
            return false;
        }
        return true;
    }

    /**
     * Whether the XContent items of a {@code _bulk} request targeting an index with the given settings are converted into a batch:
     * the index {@link #isBatchIndexingSupported(Settings) supports} batch indexing and {@link #BATCH_INDEXING} resolves to
     * {@code true}. The cluster-level kill switch is not included because it is node-local and dynamic; callers check it via
     * {@link BatchIndexingEnabled}.
     */
    public static boolean isBatchIndexingEnabled(Settings indexSettings) {
        return isBatchIndexingSupported(indexSettings) && BATCH_INDEXING.get(indexSettings);
    }

    /**
     * Whether a batch of documents, built on the coordinator or by the producer of the bulk request, can be indexed into an index
     * with the given settings through the batch path, regardless of {@link #BATCH_INDEXING}. {@link #BATCH_INDEXING} defaults to
     * {@code false} and can't be enabled for an index that doesn't support it. The cluster-level kill switch is not included, see
     * {@link #isBatchIndexingEnabled(Settings)}.
     */
    public static boolean isBatchIndexingSupported(Settings indexSettings) {
        return isBatchIndexingSupported(MODE.get(indexSettings), INDEX_MAPPER_SOURCE_MODE_SETTING.get(indexSettings));
    }

    /**
     * The batch indexing feature flag must be on, and time series indices with {@link SourceFieldMapper.Mode#STORED stored} source
     * are excluded: the batch path rebuilds {@code _source} from the batch schema, which reorders its keys, while stored source
     * promises to return the original document.
     */
    private static boolean isBatchIndexingSupported(IndexMode mode, SourceFieldMapper.Mode sourceMode) {
        return BatchIndexingEnabled.FEATURE_FLAG.isEnabled()
            && (mode != IndexMode.TIME_SERIES || sourceMode != SourceFieldMapper.Mode.STORED);
    }

    public static final Setting<Boolean> INDEX_DISABLED_BY_DEFAULT = Setting.boolSetting(
        "index.mapping.index_disabled_by_default",
        settings -> Boolean.toString(IndexSettings.MODE.get(settings).isStrictColumnar()),
        Property.IndexScope,
        Property.Final
    );

    /**
     * Controls whether columnar id mode is used. This is a proxy setting for the default based on index.mode setting.
     * Proxy mainly exists for tests to easily randomly test with columnar id mode.
     */
    public static final Setting<Boolean> USE_COLUMNAR_ID_BY_DEFAULT = Setting.boolSetting(
        "index.mapping.use_columnar_id_mode_by_default",
        settings -> {
            if (settings == null) {
                return Boolean.FALSE.toString();
            }
            IndexVersion indexVersionCreated = SETTING_INDEX_VERSION_CREATED.get(settings);
            if (indexVersionCreated.before(IndexVersions.MAPPING_ID_MODE_DEFAULT)) {
                return Boolean.FALSE.toString();
            }
            IndexMode indexMode = IndexSettings.MODE.get(settings);
            return Boolean.toString(indexMode.isStrictColumnar());
        },
        Property.IndexScope,
        Property.Final
    );

    /**
     * Controls whether the ES95 TSDB doc values codec is used for a given time series index, allowing opt-out.
     * Defaults to {@code true} for time series indices created on or after
     * {@link IndexVersions#TIME_SERIES_ES95_CODEC_DEFAULT}, and {@code false} otherwise.
     */
    public static final Setting<Boolean> TIME_SERIES_ES95_CODEC_ENABLED_SETTING = Setting.boolSetting(
        "index.time_series.es95_codec.enabled",
        settings -> Boolean.toString(es95CodecEnabledByDefault(settings)),
        Property.IndexScope,
        Property.Final
    );

    private static boolean es95CodecEnabledByDefault(final Settings settings) {
        if (settings == null || MODE.get(settings).isTsdb() == false) {
            return false;
        }
        return SETTING_INDEX_VERSION_CREATED.get(settings).onOrAfter(IndexVersions.TIME_SERIES_ES95_CODEC_DEFAULT);
    }

    /** Gates {@link #BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING} while the numeric doc values layout it opts into is under development. */
    public static final FeatureFlag BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG = new FeatureFlag("binary_numeric_doc_values");

    /**
     * Opts the numeric fields of a strict columnar index into binary doc values, which the ColumNAR codec stores as numeric
     * columns. So far only {@code long} fields write them. Off by default while the format is under development, and only
     * registered while the {@code binary_numeric_doc_values} feature flag is enabled.
     */
    public static final Setting<Boolean> BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING = Setting.boolSetting(
        "index.binary_numeric_doc_values.enabled",
        false,
        new Setting.Validator<>() {
            @Override
            public void validate(Boolean value) {}

            @Override
            public void validate(Boolean value, Map<Setting<?>, Object> settings, boolean isPresent) {
                var indexMode = (IndexMode) settings.get(MODE);
                if (isPresent && indexMode.isStrictColumnar() == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is a columnar index mode. Current mode: [%s].",
                            BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(),
                            MODE.getKey(),
                            indexMode.getName()
                        )
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(MODE);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    /** Gates the columnar membership filter settings while the filters they opt into are under development. */
    public static final FeatureFlag COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG = new FeatureFlag("columnar_membership_filter");

    /**
     * Whether the string columns of a strict columnar index keep Bloom filters, of each compressed chunk of a plain column and
     * of the escaped values of a dictionary column, which let a term or any-of query skip what cannot hold its values. On by
     * default for the fields without an index, so that benchmarks see them, on an index created on or after
     * {@link IndexVersions#COLUMNAR_MEMBERSHIP_FILTER}; older indices and other modes never write any. A field with an index writes
     * none unless its {@code bloom_filter} mapping parameter is {@code true}. Only registered while the
     * {@code columnar_membership_filter} feature flag is enabled.
     */
    public static final Setting<Boolean> COLUMNAR_MEMBERSHIP_FILTER_ENABLED_SETTING = Setting.boolSetting(
        "index.mapping.bloom_filter.enabled",
        true,
        new Setting.Validator<>() {
            @Override
            public void validate(Boolean value) {}

            @Override
            public void validate(Boolean value, Map<Setting<?>, Object> settings, boolean isPresent) {
                if (isPresent == false) {
                    return;
                }
                final var indexMode = (IndexMode) settings.get(MODE);
                if (indexMode.isStrictColumnar() == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is a columnar index mode. Current mode: [%s].",
                            COLUMNAR_MEMBERSHIP_FILTER_ENABLED_SETTING.getKey(),
                            MODE.getKey(),
                            indexMode.getName()
                        )
                    );
                }
                final var indexVersion = (IndexVersion) settings.get(SETTING_INDEX_VERSION_CREATED);
                if (indexVersion.before(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted on an index created on or after [%s].",
                            COLUMNAR_MEMBERSHIP_FILTER_ENABLED_SETTING.getKey(),
                            IndexVersions.COLUMNAR_MEMBERSHIP_FILTER
                        )
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(MODE, SETTING_INDEX_VERSION_CREATED);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final
    );

    /** Bits a value the membership filter of a chunk spends; about 1% of absent terms pass a filter at 10. */
    public static final Setting<Integer> COLUMNAR_MEMBERSHIP_FILTER_BITS_PER_VALUE_SETTING = Setting.intSetting(
        "index.mapping.bloom_filter.bits_per_value",
        10,
        4,
        32,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Legacy index setting, kept for 7.x BWC compatibility. This setting has no effect in 8.x. Do not use.
     * TODO: Remove in 9.0
     */
    @Deprecated
    public static final Setting<Integer> MAX_ADJACENCY_MATRIX_FILTERS_SETTING = Setting.intSetting(
        "index.max_adjacency_matrix_filters",
        100,
        2,
        Property.Dynamic,
        Property.IndexScope,
        Property.IndexSettingDeprecatedInV7AndRemovedInV8
    );

    public static final Setting<Boolean> USE_ES_812_POSTINGS_FORMAT = Setting.boolSetting("index.use_legacy_postings_format", settings -> {
        if (settings == null) {
            return Boolean.FALSE.toString();
        }
        IndexMode indexMode = IndexSettings.MODE.get(settings);
        return Boolean.toString(indexMode.isColumnar());
    }, Property.IndexScope, Property.Final);

    /**
     * The `index.mapping.ignore_above` setting defines the maximum length for the content of a field that will be indexed
     * or stored. If the length of the field’s content exceeds this limit, the field value will be ignored during indexing.
     * This setting is useful for `keyword`, `flattened`, and `wildcard` fields where very large values are undesirable.
     * It allows users to manage the size of indexed data by skipping fields with excessively long content. As an index-level
     * setting, it applies to all `keyword` and `wildcard` fields, as well as to keyword values within `flattened` fields.
     * When it comes to arrays, the `ignore_above` setting applies individually to each element of the array. If any element's
     * length exceeds the specified limit, only that element will be ignored during indexing, while the rest of the array will
     * still be processed. This behavior is consistent with the field-level `ignore_above` setting.
     * This setting can be overridden at the field level by specifying a custom `ignore_above` value in the field mapping.
     * <p>
     * Example usage:
     * <pre>
     * "index.mapping.ignore_above": 256
     * </pre>
     * <p>
     * NOTE: The value for `ignore_above` is the _character count_, but Lucene counts
     * bytes. Here we set the limit to `32766 / 4 = 8191` since UTF-8 characters may
     * occupy at most 4 bytes.
     */

    /**
     * Controls whether flattened fields store root-level doc values when the field has {@code index: false}.
     * When a flattened field has indexing enabled (the default), root doc values are always stored regardless
     * of this setting. When indexing is disabled, root doc values are omitted by default to save storage;
     * set this to {@code true} to force storing them (e.g. if you rely on term aggregations over root values).
     */
    public static final Setting<Boolean> STORE_FLATTENED_ROOT_DOC_VALUES = Setting.boolSetting(
        "index.mapping.flattened.store_root_doc_values",
        false,
        Property.IndexScope,
        Property.Final
    );

    /**
     * Largest value, in bytes, of a non-indexed keyword or flattened field in a columnar index mode. Lucene imposes no limit on
     * such values, so this bounds storage and scan cost. Fields that feed the inverted index or sorted-set doc values, and all
     * fields outside columnar index modes, keep Lucene's {@link IndexWriter#MAX_TERM_LENGTH} instead.
     */
    public static final Setting<ByteSizeValue> NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING = new Setting<>(
        "index.mapping.non_indexed_field.max_value_length",
        ByteSizeValue.of(1, ByteSizeUnit.MB).getStringRep(),
        s -> Setting.parseByteSize(
            s,
            ByteSizeValue.ofBytes(IndexWriter.MAX_TERM_LENGTH),
            ByteSizeValue.ofBytes(Integer.MAX_VALUE),
            "index.mapping.non_indexed_field.max_value_length"
        ),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {}

            @Override
            public void validate(ByteSizeValue value, Map<Setting<?>, Object> settings, boolean isPresent) {
                var indexMode = (IndexMode) settings.get(MODE);
                if (isPresent && indexMode.isStrictColumnar() == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is a columnar index mode. Current mode: [%s].",
                            NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING.getKey(),
                            MODE.getKey(),
                            indexMode.getName()
                        )
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                final List<Setting<?>> settings = List.of(MODE);
                return settings.iterator();
            }
        },
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    public static final Setting<Integer> IGNORE_ABOVE_SETTING = Setting.intSetting(
        "index.mapping.ignore_above",
        settings -> String.valueOf(getIgnoreAboveDefaultValue(settings)),
        0,
        Integer.MAX_VALUE,
        Property.IndexScope,
        Property.ServerlessPublic
    );

    private static int getIgnoreAboveDefaultValue(final Settings settings) {
        if (settings == null) {
            return Mapper.IgnoreAbove.IGNORE_ABOVE_DEFAULT_VALUE;
        }
        return Mapper.IgnoreAbove.getIgnoreAboveDefaultValue(
            IndexSettings.MODE.get(settings),
            IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings)
        );
    }

    public static final Setting<SeqNoFieldMapper.SeqNoIndexOptions> SEQ_NO_INDEX_OPTIONS_SETTING = Setting.enumSetting(
        SeqNoFieldMapper.SeqNoIndexOptions.class,
        settings -> {
            IndexVersion indexVersionCreated = SETTING_INDEX_VERSION_CREATED.get(settings);
            if (settings.getAsBoolean("index.disable_sequence_numbers", false)) {
                return SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY.toString();
            }
            final IndexMode indexMode = IndexSettings.MODE.get(settings);
            if (indexModeSupportsSeqNoDocValuesOnly(indexMode, indexVersionCreated)) {
                return SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY.toString();
            }
            return SeqNoFieldMapper.SeqNoIndexOptions.POINTS_AND_DOC_VALUES.toString();
        },
        "index.seq_no.index_options",
        value -> {},
        Property.IndexScope,
        Property.Final
    );

    static boolean indexModeSupportsSeqNoDocValuesOnly(IndexMode indexMode, IndexVersion indexVersionCreated) {
        if (indexMode.isStrictColumnar()) {
            return true;
        }
        return (indexMode == IndexMode.LOGSDB || indexMode.isTsdb())
            && (indexVersionCreated.onOrAfter(IndexVersions.SEQ_NO_WITHOUT_POINTS) || indexVersionCreated.equals(IndexVersions.ZERO));
    }

    public static final Setting<Boolean> INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING = Setting.boolSetting(
        "index.mapping.exclude_source_vectors",
        settings -> String.valueOf(SETTING_INDEX_VERSION_CREATED.get(settings).onOrAfter(IndexVersions.EXCLUDE_SOURCE_VECTORS_DEFAULT)),
        Property.IndexScope,
        Property.Final,
        Property.ServerlessPublic
    );

    public static final Setting<Boolean> DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING = Setting.boolSetting(
        "index.dense_vector.experimental_features",
        // snapshot should use new experimental formats
        // enabling with slice feature as well for ease of testing
        Build.current().isSnapshot() || SliceIndexing.SLICE_FEATURE_FLAG.isEnabled(),
        Property.IndexScope,
        Property.Final
    );

    public static final Setting<Boolean> INTRA_MERGE_PARALLELISM_ENABLED_SETTING = Setting.boolSetting(
        "index.merge.intra_merge_parallelism_enabled",
        // default to true with snapshot for now, false otherwise.
        Build.current().isSnapshot(),
        Property.IndexScope,
        Property.Dynamic
    );

    /**
     * Whether an index was created by a stateful 9.5.2 or later node. Index version 9_111 (UPGRADE_TO_LUCENE_10_5_1) was backported to
     * 9.5.2, but the changes gated on 9_108 (COLUMNAR_DISABLE_SEQUENCE_NUMBERS_DATA_STREAMS_ONLY), 9_109
     * (ID_FIELD_USE_DEFAULT_POSTINGS_FORMAT) and 9_110 (DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS) were not, so such an index has a version above
     * those gates without having had the new behavior. Stateless has all of them, and the 9_111_0_xx versions are the only ones a stateful
     * 9.5 index can have in that range.
     *
     * <p>Indices created by 9.5.0 and 9.5.1 are not matched on purpose: their versions are below 9_108, so the plain "before the gate"
     * checks already give them the same legacy behavior.
     */
    public static boolean createdInStateful95(IndexVersion version, boolean stateless) {
        return stateless == false
            && version.between(IndexVersions.UPGRADE_TO_LUCENE_10_5_1, IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG);
    }

    /**
     * Resolves {@link #DISABLE_SEQUENCE_NUMBERS} for an index from its metadata settings alone. The default depends on whether the
     * node is stateless (see {@link #createdInStateful95}), which index metadata settings do not carry, so the node settings must be
     * merged in when the setting is not explicitly set.
     */
    public static boolean sequenceNumbersDisabled(Settings indexMetadataSettings, Settings nodeSettings) {
        if (DISABLE_SEQUENCE_NUMBERS.exists(indexMetadataSettings)) {
            return DISABLE_SEQUENCE_NUMBERS.get(indexMetadataSettings);
        }
        return DISABLE_SEQUENCE_NUMBERS.get(Settings.builder().put(nodeSettings).put(indexMetadataSettings).build());
    }

    public static final Setting<Boolean> DISABLE_SEQUENCE_NUMBERS = Setting.boolSetting("index.disable_sequence_numbers", settings -> {
        if (settings == null) {
            return Boolean.FALSE.toString();
        }
        IndexMode indexMode = IndexSettings.MODE.get(settings);
        if (indexMode.isStrictColumnar()) {
            var indexVersion = SETTING_INDEX_VERSION_CREATED.get(settings);
            // BWC only: columnar indices created before the gate disabled sequence numbers for all columnar indices. From the gate this
            // is done per index at creation, for data-stream backing indices only (see IndexMode.IndexModeSettingsProvider).
            if ((indexVersion.onOrAfter(IndexVersions.DISABLE_SEQUENCE_NUMBERS)
                && indexVersion.before(IndexVersions.COLUMNAR_DISABLE_SEQUENCE_NUMBERS_DATA_STREAMS_ONLY))
                || createdInStateful95(indexVersion, DiscoveryNode.isStateless(settings))) {
                return Boolean.TRUE.toString();
            }
        }
        return Boolean.FALSE.toString();
    }, new Setting.Validator<>() {
        @Override
        public void validate(Boolean enabled) {}

        @Override
        public void validate(Boolean enabled, Map<Setting<?>, Object> settings) {
            if (enabled) {
                var indexVersion = (IndexVersion) settings.get(SETTING_INDEX_VERSION_CREATED);
                if (indexVersion.equals(IndexVersions.ZERO)) {
                    // Settings are validated in different places before a real indexVersion has been assigned or is missing for other
                    // reasons (eg. composable index templates). In those cases IndexVersion.ZERO is used as fallback value, and we
                    // don't want to fail those validations so we return early here because the next two validation checks require
                    // the IndexMetadata.SETTING_INDEX_VERSION_CREATED to be set. At index creation time we _will_ validate with the
                    // creation version.
                    return;
                }
                if (indexVersion.onOrAfter(IndexVersions.DISABLE_SEQUENCE_NUMBERS) == false) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted for indexVersion [%s] or later. Current indexVersion: [%s].",
                            DISABLE_SEQUENCE_NUMBERS.getKey(),
                            IndexVersions.DISABLE_SEQUENCE_NUMBERS,
                            indexVersion
                        )
                    );
                }
                // Sequence numbers cannot be trimmed for points, so we enforce doc values only usage
                var seqNoIndexOptions = (SeqNoFieldMapper.SeqNoIndexOptions) settings.get(SEQ_NO_INDEX_OPTIONS_SETTING);
                if (seqNoIndexOptions != SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY) {
                    throw new IllegalArgumentException(
                        String.format(
                            Locale.ROOT,
                            "The setting [%s] is only permitted when [%s] is set to [%s]. Current value: [%s].",
                            DISABLE_SEQUENCE_NUMBERS.getKey(),
                            SEQ_NO_INDEX_OPTIONS_SETTING.getKey(),
                            SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY,
                            seqNoIndexOptions
                        )
                    );
                }
            }
        }

        @Override
        public Iterator<Setting<?>> settings() {
            List<Setting<?>> list = List.of(SETTING_INDEX_VERSION_CREATED, SEQ_NO_INDEX_OPTIONS_SETTING);
            return list.iterator();
        }
    }, Property.IndexScope, Property.Final);

    public static final Setting<Boolean> DYNAMIC_STRINGS_AUTO_TEXT = Setting.boolSetting(
        "index.mapping.dynamic_strings.auto_text",
        settings -> {
            IndexMode mode = IndexSettings.MODE.get(settings);
            boolean disableAutoTextByDefault = mode == IndexMode.COLUMNAR || mode == IndexMode.LOGSDB_COLUMNAR;
            return Boolean.toString(disableAutoTextByDefault == false);
        },
        value -> {},
        Property.Dynamic,
        Property.IndexScope
    );

    /**
     * Whether a dynamically mapped string that becomes a {@code text} field also gets an automatic {@code .keyword}
     * multi-field. Only consulted when {@link #DYNAMIC_STRINGS_AUTO_TEXT} is enabled, since otherwise the string is
     * mapped as a keyword to begin with.
     * <p>
     * Strict columnar modes default to {@code false}: the text field already has its own doc-values column there, which
     * serves value retrieval, aggregations and sorting, so the keyword multi-field would store a second copy of every
     * dynamic string. Exact, case-sensitive term filtering still requires mapping such a field explicitly.
     */
    public static final Setting<Boolean> DYNAMIC_STRINGS_AUTO_KEYWORD_SUBFIELD = Setting.boolSetting(
        "index.mapping.dynamic_strings.auto_keyword_subfield",
        settings -> Boolean.toString(IndexSettings.MODE.get(settings).isStrictColumnar() == false),
        value -> {},
        Property.Dynamic,
        Property.IndexScope
    );

    private final Index index;
    private final IndexVersion version;
    private final Logger logger;
    private final String nodeName;
    private final Settings nodeSettings;
    private final boolean stateless;

    /**
     * The {@link IndexMode "mode"} of the index.
     */
    private final IndexMode mode;
    /**
     * The bounds for {@code @timestamp} on this index or
     * {@code null} if there are no bounds.
     */
    private volatile TimestampBounds timestampBounds;

    // volatile fields are updated via #updateIndexMetadata(IndexMetadata) under lock
    private volatile Settings settings;
    private volatile IndexMetadata indexMetadata;
    private volatile List<String> defaultFields;
    private final boolean queryStringLenient;
    private final boolean queryStringAnalyzeWildcard;
    private final boolean queryStringAllowLeadingWildcard;
    private final boolean defaultAllowUnmappedFields;
    private volatile Translog.Durability durability;
    private volatile TimeValue syncInterval;
    private volatile TimeValue refreshInterval;
    private final boolean fastRefresh;
    private volatile ByteSizeValue flushThresholdSize;
    private volatile TimeValue flushThresholdAge;
    private volatile ByteSizeValue generationThresholdSize;
    private volatile ByteSizeValue flushAfterMergeThresholdSize;
    private final MergeSchedulerConfig mergeSchedulerConfig;
    private final MergePolicyConfig mergePolicyConfig;
    private final Supplier<IndexSortConfig> indexSortConfig;
    private final IndexScopedSettings scopedSettings;
    private long gcDeletesInMillis = DEFAULT_GC_DELETES.millis();
    private final boolean softDeleteEnabled;
    private volatile long softDeleteRetentionOperations;
    private final boolean es87TSDBCodecEnabled;
    private final boolean batchIndexingSupported;
    private final boolean logsdbRouteOnSortFields;
    private final boolean logsdbSortOnHostName;
    private final boolean logsdbAddHostNameField;
    private final boolean sliceEnabled;
    private volatile long retentionLeaseMillis;

    /**
     * The maximum age of a retention lease before it is considered expired.
     *
     * @return the maximum age
     */
    public long getRetentionLeaseMillis() {
        return retentionLeaseMillis;
    }

    private void setRetentionLeaseMillis(final TimeValue retentionLease) {
        this.retentionLeaseMillis = retentionLease.millis();
    }

    private volatile boolean warmerEnabled;
    private volatile int maxResultWindow;
    private volatile int maxInnerResultWindow;
    private volatile int maxRescoreWindow;
    private volatile int maxDocvalueFields;
    private volatile int maxScriptFields;
    private volatile int maxTokenCount;
    private volatile int maxAnalyzeCharCount;
    private volatile int maxNgramDiff;
    private volatile int maxShingleDiff;
    private volatile DenseVectorFieldMapper.FilterHeuristic hnswFilterHeuristic;
    private volatile boolean earlyTermination;
    private volatile float postFilterSelectivityThreshold;
    private volatile TimeValue searchIdleAfter;
    private volatile int maxAnalyzedOffset;
    private volatile int maxNumberOfFragments;
    private volatile boolean weightMatchesEnabled;
    private volatile int maxTermsCount;
    private volatile String defaultPipeline;
    private volatile String requiredPipeline;
    private volatile long mappingNestedFieldsLimit;
    private volatile long mappingNestedParentsLimit;
    private volatile long mappingNestedDocsLimit;
    private volatile long mappingArrayObjectsLimit;
    private volatile long mappingTotalFieldsLimit;
    private volatile boolean ignoreDynamicFieldsBeyondLimit;
    private volatile boolean ignoreDynamicFieldNamesBeyondLimit;
    private volatile boolean combineDynamicMappingUpdates;
    private volatile long mappingDepthLimit;
    private volatile long mappingFieldNameLengthLimit;
    private volatile long mappingDimensionFieldsLimit;
    private volatile boolean requestCacheEnabled;
    private volatile boolean skipIgnoredSourceWrite;
    private volatile boolean skipIgnoredSourceRead;
    private volatile boolean dynamicStringsAutoText;
    private volatile boolean dynamicStringsAutoKeywordSubfield;
    private final SourceFieldMapper.Mode indexMappingSourceMode;
    private final boolean recoverySourceEnabled;
    private final boolean recoverySourceSyntheticEnabled;
    private final int ignoreAbove;
    private final int nonIndexedFieldMaxValueLength;
    private final boolean useDocValuesSkipper;
    private final boolean useDocValuesSkipperForHostname;
    private final boolean useTimeSeriesSyntheticId;
    private final SyntheticIdBloomFilterSettings syntheticIdBloomFilterSettings;
    private final boolean useTimeSeriesDocValuesFormat;
    private final boolean useTimeSeriesDocValuesFormatLargeNumericBlockSize;
    private final boolean useTimeSeriesDocValuesFormatLargeBinaryBlockSize;
    private final boolean timeSeriesEs95CodecEnabled;
    private final boolean binaryNumericDocValues;
    private final boolean columnarMembershipFilterSupported;
    private final boolean columnarMembershipFilterEnabled;
    private final int columnarMembershipFilterBitsPerValue;
    private final boolean useEs812PostingsFormat;
    private final boolean disableSequenceNumbers;
    private final boolean indexDisabledByDefault;
    private final boolean useColumnarIdByDefault;

    /**
     * The maximum number of refresh listeners allows on this shard.
     */
    private volatile int maxRefreshListeners;
    /**
     * The maximum number of slices allowed in a scroll request.
     */
    private volatile int maxSlicesPerScroll;

    /**
     * The maximum length of regex string allowed in a regexp query.
     */
    private volatile int maxRegexLength;

    /**
     * Is intra merge parallelism enabled
     */
    private volatile boolean intraMergeParallelismEnabled;

    private final IndexRouting indexRouting;
    private final SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions;

    /**
     * The default mode for storing source, for all mappers not overriding this setting.
     * This is only relevant for indexes configured with synthetic-source code.
     */
    public Mapper.SourceKeepMode sourceKeepMode() {
        return sourceKeepMode;
    }

    private final Mapper.SourceKeepMode sourceKeepMode;

    /**
     * Returns the default search fields for this index.
     */
    public List<String> getDefaultFields() {
        return defaultFields;
    }

    private void setDefaultFields(List<String> defaultFields) {
        this.defaultFields = defaultFields;
    }

    /**
     * Returns <code>true</code> if query string parsing should be lenient. The default is <code>false</code>
     */
    public boolean isQueryStringLenient() {
        return queryStringLenient;
    }

    /**
     * Returns <code>true</code> if the query string should analyze wildcards. The default is <code>false</code>
     */
    public boolean isQueryStringAnalyzeWildcard() {
        return queryStringAnalyzeWildcard;
    }

    /**
     * Returns <code>true</code> if the query string parser should allow leading wildcards. The default is <code>true</code>
     */
    public boolean isQueryStringAllowLeadingWildcard() {
        return queryStringAllowLeadingWildcard;
    }

    /**
     * Returns <code>true</code> if queries should be lenient about unmapped fields. The default is <code>true</code>
     */
    public boolean isDefaultAllowUnmappedFields() {
        return defaultAllowUnmappedFields;
    }

    /**
     * Returns <code>true</code> if routing on sort fields is enabled for LogsDB. The default is <code>false</code>
     */
    public boolean logsdbRouteOnSortFields() {
        return logsdbRouteOnSortFields;
    }

    public boolean isSliceEnabled() {
        return sliceEnabled;
    }

    /**
     * @see #retainsUnmappedFields(IndexVersion, Settings)
     */
    public boolean retainsUnmappedFields() {
        return retainsUnmappedFields(version, settings);
    }

    /**
     * Returns <code>true</code> if the index is in logsdb mode and needs a [host.name] keyword field. The default is <code>false</code>
     */
    public boolean logsdbAddHostNameField() {
        return logsdbAddHostNameField;
    }

    /**
     * Creates a new {@link IndexSettings} instance. The given node settings will be merged with the settings in the metadata
     * while index level settings will overwrite node settings.
     *
     * @param indexMetadata the index metadata this settings object is associated with
     * @param nodeSettings the nodes settings this index is allocated on.
     */
    public IndexSettings(final IndexMetadata indexMetadata, final Settings nodeSettings) {
        this(indexMetadata, nodeSettings, IndexScopedSettings.DEFAULT_SCOPED_SETTINGS);
    }

    /**
     * Creates a new {@link IndexSettings} instance. The given node settings will be merged with the settings in the metadata
     * while index level settings will overwrite node settings.
     *
     * @param indexMetadata the index metadata this settings object is associated with
     * @param nodeSettings the nodes settings this index is allocated on.
     */
    public IndexSettings(final IndexMetadata indexMetadata, final Settings nodeSettings, IndexScopedSettings indexScopedSettings) {
        scopedSettings = indexScopedSettings.copy(nodeSettings, indexMetadata);
        this.nodeSettings = nodeSettings;
        this.stateless = DiscoveryNode.isStateless(nodeSettings);
        this.settings = Settings.builder().put(nodeSettings).put(indexMetadata.getSettings()).build();
        this.index = indexMetadata.getIndex();
        version = SETTING_INDEX_VERSION_CREATED.get(settings);
        logger = Loggers.getLogger(getClass(), index);
        nodeName = Node.NODE_NAME_SETTING.get(settings);
        this.indexMetadata = indexMetadata;
        mode = scopedSettings.get(MODE);
        if (scopedSettings.get(DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING)
            && DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.exists(indexMetadata.getSettings())) {
            logger.warn(
                "The setting [{}] is enabled; backwards compatibility is not guaranteed for index [{}]",
                DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.getKey(),
                index.getName()
            );
        }
        this.timestampBounds = mode.getTimestampBound(indexMetadata);
        if (timestampBounds != null) {
            scopedSettings.addSettingsUpdateConsumer(IndexSettings.TIME_SERIES_END_TIME, endTime -> {
                this.timestampBounds = TimestampBounds.updateEndTime(this.timestampBounds, endTime);
            });
        }
        this.queryStringLenient = QUERY_STRING_LENIENT_SETTING.get(settings);
        this.queryStringAnalyzeWildcard = QUERY_STRING_ANALYZE_WILDCARD.get(nodeSettings);
        this.queryStringAllowLeadingWildcard = QUERY_STRING_ALLOW_LEADING_WILDCARD.get(nodeSettings);
        this.defaultAllowUnmappedFields = scopedSettings.get(ALLOW_UNMAPPED);
        this.durability = scopedSettings.get(INDEX_TRANSLOG_DURABILITY_SETTING);
        defaultFields = scopedSettings.get(DEFAULT_FIELD_SETTING);
        syncInterval = INDEX_TRANSLOG_SYNC_INTERVAL_SETTING.get(settings);
        refreshInterval = scopedSettings.get(INDEX_REFRESH_INTERVAL_SETTING);
        fastRefresh = scopedSettings.get(INDEX_FAST_REFRESH_SETTING);
        if (fastRefresh) {
            if (DiscoveryNode.isStateless(nodeSettings) == false) {
                throw new IllegalArgumentException(INDEX_FAST_REFRESH_SETTING.getKey() + " is allowed only in stateless");
            }
            if (indexMetadata.isSystem() == false) {
                throw new IllegalArgumentException(INDEX_FAST_REFRESH_SETTING.getKey() + " is allowed only for system indices");
            }
        }
        flushThresholdSize = scopedSettings.get(INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING);
        flushThresholdAge = scopedSettings.get(INDEX_TRANSLOG_FLUSH_THRESHOLD_AGE_SETTING);
        generationThresholdSize = scopedSettings.get(INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING);
        flushAfterMergeThresholdSize = scopedSettings.get(INDEX_FLUSH_AFTER_MERGE_THRESHOLD_SIZE_SETTING);
        mergeSchedulerConfig = new MergeSchedulerConfig(this);
        gcDeletesInMillis = scopedSettings.get(INDEX_GC_DELETES_SETTING).getMillis();
        softDeleteEnabled = scopedSettings.get(INDEX_SOFT_DELETES_SETTING);
        assert softDeleteEnabled || version.before(IndexVersions.V_8_0_0) : "soft deletes must be enabled in version " + version;
        softDeleteRetentionOperations = scopedSettings.get(INDEX_SOFT_DELETES_RETENTION_OPERATIONS_SETTING);
        retentionLeaseMillis = scopedSettings.get(INDEX_SOFT_DELETES_RETENTION_LEASE_PERIOD_SETTING).millis();
        warmerEnabled = scopedSettings.get(INDEX_WARMER_ENABLED_SETTING);
        maxResultWindow = scopedSettings.get(MAX_RESULT_WINDOW_SETTING);
        maxInnerResultWindow = scopedSettings.get(MAX_INNER_RESULT_WINDOW_SETTING);
        maxRescoreWindow = scopedSettings.get(MAX_RESCORE_WINDOW_SETTING);
        maxDocvalueFields = scopedSettings.get(MAX_DOCVALUE_FIELDS_SEARCH_SETTING);
        maxScriptFields = scopedSettings.get(MAX_SCRIPT_FIELDS_SETTING);
        maxTokenCount = scopedSettings.get(MAX_TOKEN_COUNT_SETTING);
        maxAnalyzeCharCount = scopedSettings.get(MAX_ANALYZE_CHAR_COUNT_SETTING);
        maxNgramDiff = scopedSettings.get(MAX_NGRAM_DIFF_SETTING);
        maxShingleDiff = scopedSettings.get(MAX_SHINGLE_DIFF_SETTING);
        maxRefreshListeners = scopedSettings.get(MAX_REFRESH_LISTENERS_PER_SHARD);
        maxSlicesPerScroll = scopedSettings.get(MAX_SLICES_PER_SCROLL);
        maxAnalyzedOffset = scopedSettings.get(MAX_ANALYZED_OFFSET_SETTING);
        maxNumberOfFragments = scopedSettings.get(MAX_NUMBER_OF_FRAGMENTS_SETTING);
        weightMatchesEnabled = scopedSettings.get(WEIGHT_MATCHES_MODE_ENABLED_SETTING);
        maxTermsCount = scopedSettings.get(MAX_TERMS_COUNT_SETTING);
        maxRegexLength = scopedSettings.get(MAX_REGEX_LENGTH_SETTING);
        this.mergePolicyConfig = new MergePolicyConfig(logger, this);
        sliceEnabled = scopedSettings.get(SLICE_ENABLED);
        IndexSortConfig.validateSortSettings(settings);
        // Parses the index sort when first used, so that tools that read index settings without plugins don't need its parser
        this.indexSortConfig = CachedSupplier.wrap(() -> new IndexSortConfig(this));
        searchIdleAfter = scopedSettings.get(INDEX_SEARCH_IDLE_AFTER);
        defaultPipeline = scopedSettings.get(DEFAULT_PIPELINE);
        mappingNestedFieldsLimit = scopedSettings.get(INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING);
        mappingNestedParentsLimit = scopedSettings.get(INDEX_MAPPING_NESTED_PARENTS_LIMIT_SETTING);
        mappingNestedDocsLimit = scopedSettings.get(INDEX_MAPPING_NESTED_DOCS_LIMIT_SETTING);
        mappingArrayObjectsLimit = scopedSettings.get(INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING);
        mappingTotalFieldsLimit = scopedSettings.get(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING);
        ignoreDynamicFieldsBeyondLimit = scopedSettings.get(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING);
        ignoreDynamicFieldNamesBeyondLimit = scopedSettings.get(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LENGTH_SETTING);
        combineDynamicMappingUpdates = resolveCombineDynamicMappingUpdates(indexMetadata.getSettings());
        mappingDepthLimit = scopedSettings.get(INDEX_MAPPING_DEPTH_LIMIT_SETTING);
        mappingFieldNameLengthLimit = scopedSettings.get(INDEX_MAPPING_FIELD_NAME_LENGTH_LIMIT_SETTING);
        mappingDimensionFieldsLimit = scopedSettings.get(INDEX_MAPPING_DIMENSION_FIELDS_LIMIT_SETTING);
        indexRouting = IndexRouting.fromIndexMetadata(indexMetadata);
        sourceKeepMode = scopedSettings.get(Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING);
        es87TSDBCodecEnabled = scopedSettings.get(TIME_SERIES_ES87TSDB_CODEC_ENABLED_SETTING);
        batchIndexingSupported = isBatchIndexingSupported(indexMetadata.getSettings());
        requestCacheEnabled = scopedSettings.get(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING);
        logsdbRouteOnSortFields = scopedSettings.get(LOGSDB_ROUTE_ON_SORT_FIELDS);
        logsdbSortOnHostName = scopedSettings.get(LOGSDB_SORT_ON_HOST_NAME);
        logsdbAddHostNameField = scopedSettings.get(LOGSDB_ADD_HOST_NAME_FIELD);
        skipIgnoredSourceWrite = scopedSettings.get(IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_WRITE_SETTING);
        skipIgnoredSourceRead = scopedSettings.get(IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_READ_SETTING);
        hnswFilterHeuristic = scopedSettings.get(DenseVectorFieldMapper.HNSW_FILTER_HEURISTIC);
        earlyTermination = scopedSettings.get(DenseVectorFieldMapper.HNSW_EARLY_TERMINATION);
        postFilterSelectivityThreshold = scopedSettings.get(DenseVectorFieldMapper.POST_FILTER_SELECTIVITY_THRESHOLD);
        indexMappingSourceMode = scopedSettings.get(INDEX_MAPPER_SOURCE_MODE_SETTING);
        recoverySourceEnabled = RecoverySettings.INDICES_RECOVERY_SOURCE_ENABLED_SETTING.get(nodeSettings);
        recoverySourceSyntheticEnabled = DiscoveryNode.isStateless(nodeSettings) == false
            && scopedSettings.get(RECOVERY_USE_SYNTHETIC_SOURCE_SETTING);
        ignoreAbove = scopedSettings.get(IGNORE_ABOVE_SETTING);
        nonIndexedFieldMaxValueLength = Math.toIntExact(scopedSettings.get(NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING).getBytes());
        useDocValuesSkipper = scopedSettings.get(USE_DOC_VALUES_SKIPPER);
        useDocValuesSkipperForHostname = USE_DOC_VALUES_SKIPPER.exists(settings)
            ? scopedSettings.get(USE_DOC_VALUES_SKIPPER)
            : version.onOrAfter(IndexVersions.SKIPPERS_ENABLED_BY_DEFAULT) && version.before(IndexVersions.SKIPPER_DEFAULTS_ONLY_ON_TSDB);
        indexDisabledByDefault = scopedSettings.get(INDEX_DISABLED_BY_DEFAULT);
        useColumnarIdByDefault = scopedSettings.get(USE_COLUMNAR_ID_BY_DEFAULT);
        seqNoIndexOptions = scopedSettings.get(SEQ_NO_INDEX_OPTIONS_SETTING);
        useTimeSeriesDocValuesFormat = scopedSettings.get(USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING);
        useTimeSeriesDocValuesFormatLargeNumericBlockSize = scopedSettings.get(USE_TIME_SERIES_DOC_VALUES_FORMAT_LARGE_BLOCK_SIZE);
        useTimeSeriesDocValuesFormatLargeBinaryBlockSize = scopedSettings.get(USE_TIME_SERIES_DOC_VALUES_FORMAT_LARGE_BINARY_BLOCK_SIZE);
        timeSeriesEs95CodecEnabled = scopedSettings.get(TIME_SERIES_ES95_CODEC_ENABLED_SETTING);
        binaryNumericDocValues = BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled()
            && scopedSettings.get(BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING);
        columnarMembershipFilterSupported = COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled()
            && mode.isStrictColumnar()
            && version.onOrAfter(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER);
        columnarMembershipFilterEnabled = scopedSettings.get(COLUMNAR_MEMBERSHIP_FILTER_ENABLED_SETTING);
        columnarMembershipFilterBitsPerValue = scopedSettings.get(COLUMNAR_MEMBERSHIP_FILTER_BITS_PER_VALUE_SETTING);
        useEs812PostingsFormat = scopedSettings.get(USE_ES_812_POSTINGS_FORMAT);
        intraMergeParallelismEnabled = scopedSettings.get(INTRA_MERGE_PARALLELISM_ENABLED_SETTING);
        useTimeSeriesSyntheticId = scopedSettings.get(SYNTHETIC_ID);
        syntheticIdBloomFilterSettings = SyntheticIdBloomFilterSettings.fromScopedSettings(scopedSettings);
        if (indexMetadata.useTimeSeriesSyntheticId() != useTimeSeriesSyntheticId) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "The setting [%s] is set to [%s] but index metadata has a different value [%s].",
                    SYNTHETIC_ID.getKey(),
                    useTimeSeriesSyntheticId,
                    indexMetadata.useTimeSeriesSyntheticId()
                )
            );
        }
        if (recoverySourceSyntheticEnabled) {
            if (DiscoveryNode.isStateless(settings)) {
                throw new IllegalArgumentException("synthetic recovery source is only allowed in stateful");
            }
            // Verify that all nodes can handle this setting
            if (version.before(IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY)
                && version.between(
                    IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BACKPORT,
                    IndexVersions.UPGRADE_TO_LUCENE_10_0_0
                ) == false) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "The setting [%s] is unavailable on this cluster because some nodes are running older "
                            + "versions that do not support it. Please upgrade all nodes to the latest version "
                            + "and try again.",
                        RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey()
                    )
                );
            }
        }
        disableSequenceNumbers = DISABLE_SEQUENCE_NUMBERS.get(settings);
        dynamicStringsAutoText = DYNAMIC_STRINGS_AUTO_TEXT.get(settings);
        dynamicStringsAutoKeywordSubfield = DYNAMIC_STRINGS_AUTO_KEYWORD_SUBFIELD.get(settings);
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_COMPOUND_FORMAT_SETTING,
            mergePolicyConfig::setCompoundFormatThreshold
        );
        scopedSettings.addSettingsUpdateConsumer(MergePolicyConfig.INDEX_MERGE_POLICY_TYPE_SETTING, mergePolicyConfig::setMergePolicyType);
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_DELETES_PCT_ALLOWED_SETTING,
            mergePolicyConfig::setDeletesPctAllowed
        );
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_EXPUNGE_DELETES_ALLOWED_SETTING,
            mergePolicyConfig::setExpungeDeletesAllowed
        );
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_FLOOR_SEGMENT_SETTING,
            mergePolicyConfig::setFloorSegmentSetting
        );
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGE_AT_ONCE_SETTING,
            mergePolicyConfig::setMaxMergesAtOnce
        );
        scopedSettings.addSettingsUpdateConsumer(MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGE_AT_ONCE_EXPLICIT_SETTING, ignored -> {});
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_MAX_MERGED_SEGMENT_SETTING,
            mergePolicyConfig::setMaxMergedSegment
        );
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_SEGMENTS_PER_TIER_SETTING,
            mergePolicyConfig::setSegmentsPerTier
        );
        scopedSettings.addSettingsUpdateConsumer(
            MergePolicyConfig.INDEX_MERGE_POLICY_MERGE_FACTOR_SETTING,
            mergePolicyConfig::setMergeFactor
        );

        scopedSettings.addSettingsUpdateConsumer(
            MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING,
            MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING,
            (maxThreadCount, maxMergeCount) -> {
                mergeSchedulerConfig.setMaxThreadAndMergeCount(maxThreadCount, maxMergeCount);
                warnIfMergeSchedulerMaxThreadCountClamped();
            }
        );
        scopedSettings.addSettingsUpdateConsumer(MergeSchedulerConfig.AUTO_THROTTLE_SETTING, mergeSchedulerConfig::setAutoThrottle);
        scopedSettings.addSettingsUpdateConsumer(INDEX_TRANSLOG_DURABILITY_SETTING, this::setTranslogDurability);
        scopedSettings.addSettingsUpdateConsumer(INDEX_TRANSLOG_SYNC_INTERVAL_SETTING, this::setTranslogSyncInterval);
        scopedSettings.addSettingsUpdateConsumer(MAX_RESULT_WINDOW_SETTING, this::setMaxResultWindow);
        scopedSettings.addSettingsUpdateConsumer(MAX_INNER_RESULT_WINDOW_SETTING, this::setMaxInnerResultWindow);
        scopedSettings.addSettingsUpdateConsumer(MAX_RESCORE_WINDOW_SETTING, this::setMaxRescoreWindow);
        scopedSettings.addSettingsUpdateConsumer(MAX_DOCVALUE_FIELDS_SEARCH_SETTING, this::setMaxDocvalueFields);
        scopedSettings.addSettingsUpdateConsumer(MAX_SCRIPT_FIELDS_SETTING, this::setMaxScriptFields);
        scopedSettings.addSettingsUpdateConsumer(MAX_TOKEN_COUNT_SETTING, this::setMaxTokenCount);
        scopedSettings.addSettingsUpdateConsumer(MAX_ANALYZE_CHAR_COUNT_SETTING, this::setMaxAnalyzeCharCount);
        scopedSettings.addSettingsUpdateConsumer(MAX_NGRAM_DIFF_SETTING, this::setMaxNgramDiff);
        scopedSettings.addSettingsUpdateConsumer(MAX_SHINGLE_DIFF_SETTING, this::setMaxShingleDiff);
        scopedSettings.addSettingsUpdateConsumer(INDEX_WARMER_ENABLED_SETTING, this::setEnableWarmer);
        scopedSettings.addSettingsUpdateConsumer(INDEX_GC_DELETES_SETTING, this::setGCDeletes);
        scopedSettings.addSettingsUpdateConsumer(INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING, this::setTranslogFlushThresholdSize);
        scopedSettings.addSettingsUpdateConsumer(INDEX_TRANSLOG_FLUSH_THRESHOLD_AGE_SETTING, this::setTranslogFlushThresholdAge);
        scopedSettings.addSettingsUpdateConsumer(INDEX_FLUSH_AFTER_MERGE_THRESHOLD_SIZE_SETTING, this::setFlushAfterMergeThresholdSize);
        scopedSettings.addSettingsUpdateConsumer(INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING, this::setGenerationThresholdSize);
        scopedSettings.addSettingsUpdateConsumer(INDEX_REFRESH_INTERVAL_SETTING, this::setRefreshInterval);
        scopedSettings.addSettingsUpdateConsumer(MAX_REFRESH_LISTENERS_PER_SHARD, this::setMaxRefreshListeners);
        scopedSettings.addSettingsUpdateConsumer(MAX_ANALYZED_OFFSET_SETTING, this::setHighlightMaxAnalyzedOffset);
        scopedSettings.addSettingsUpdateConsumer(MAX_NUMBER_OF_FRAGMENTS_SETTING, this::setHighlightMaxNumberOfFragments);
        scopedSettings.addSettingsUpdateConsumer(WEIGHT_MATCHES_MODE_ENABLED_SETTING, this::setWeightMatchesEnabled);
        scopedSettings.addSettingsUpdateConsumer(MAX_TERMS_COUNT_SETTING, this::setMaxTermsCount);
        scopedSettings.addSettingsUpdateConsumer(MAX_SLICES_PER_SCROLL, this::setMaxSlicesPerScroll);
        scopedSettings.addSettingsUpdateConsumer(DEFAULT_FIELD_SETTING, this::setDefaultFields);
        scopedSettings.addSettingsUpdateConsumer(INDEX_SEARCH_IDLE_AFTER, this::setSearchIdleAfter);
        scopedSettings.addSettingsUpdateConsumer(MAX_REGEX_LENGTH_SETTING, this::setMaxRegexLength);
        scopedSettings.addSettingsUpdateConsumer(DEFAULT_PIPELINE, this::setDefaultPipeline);
        scopedSettings.addSettingsUpdateConsumer(FINAL_PIPELINE, this::setRequiredPipeline);
        scopedSettings.addSettingsUpdateConsumer(INDEX_SOFT_DELETES_RETENTION_OPERATIONS_SETTING, this::setSoftDeleteRetentionOperations);
        scopedSettings.addSettingsUpdateConsumer(INDEX_SOFT_DELETES_RETENTION_LEASE_PERIOD_SETTING, this::setRetentionLeaseMillis);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING, this::setMappingNestedFieldsLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_NESTED_PARENTS_LIMIT_SETTING, this::setMappingNestedParentsLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_NESTED_DOCS_LIMIT_SETTING, this::setMappingNestedDocsLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_ARRAY_OBJECTS_LIMIT_SETTING, this::setMappingArrayObjectsLimit);
        scopedSettings.addSettingsUpdateConsumer(
            INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING,
            this::setIgnoreDynamicFieldsBeyondLimit
        );
        scopedSettings.addSettingsUpdateConsumer(
            updated -> this.combineDynamicMappingUpdates = resolveCombineDynamicMappingUpdates(updated),
            List.of(INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING)
        );
        scopedSettings.addSettingsUpdateConsumer(
            INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LENGTH_SETTING,
            this::setIgnoreDynamicFieldNamesBeyondLimit
        );
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING, this::setMappingTotalFieldsLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_DEPTH_LIMIT_SETTING, this::setMappingDepthLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_FIELD_NAME_LENGTH_LIMIT_SETTING, this::setMappingFieldNameLengthLimit);
        scopedSettings.addSettingsUpdateConsumer(INDEX_MAPPING_DIMENSION_FIELDS_LIMIT_SETTING, this::setMappingDimensionFieldsLimit);
        scopedSettings.addSettingsUpdateConsumer(IndicesRequestCache.INDEX_CACHE_REQUEST_ENABLED_SETTING, this::setRequestCacheEnabled);
        scopedSettings.addSettingsUpdateConsumer(
            IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_WRITE_SETTING,
            this::setSkipIgnoredSourceWrite
        );
        scopedSettings.addSettingsUpdateConsumer(IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_READ_SETTING, this::setSkipIgnoredSourceRead);
        scopedSettings.addSettingsUpdateConsumer(DenseVectorFieldMapper.HNSW_FILTER_HEURISTIC, this::setHnswFilterHeuristic);
        scopedSettings.addSettingsUpdateConsumer(DenseVectorFieldMapper.HNSW_EARLY_TERMINATION, this::setHnswEarlyTermination);
        scopedSettings.addSettingsUpdateConsumer(
            DenseVectorFieldMapper.POST_FILTER_SELECTIVITY_THRESHOLD,
            this::setPostFilterSelectivityThreshold
        );
        scopedSettings.addSettingsUpdateConsumer(INTRA_MERGE_PARALLELISM_ENABLED_SETTING, this::setIntraMergeParallelismEnabled);
        scopedSettings.addSettingsUpdateConsumer(DYNAMIC_STRINGS_AUTO_TEXT, this::setDynamicStringsAutoText);
        scopedSettings.addSettingsUpdateConsumer(DYNAMIC_STRINGS_AUTO_KEYWORD_SUBFIELD, this::setDynamicStringsAutoKeywordSubfield);
    }

    private void setSearchIdleAfter(TimeValue searchIdleAfter) {
        this.searchIdleAfter = searchIdleAfter;
    }

    private void setTranslogFlushThresholdSize(ByteSizeValue byteSizeValue) {
        this.flushThresholdSize = byteSizeValue;
    }

    private void setTranslogFlushThresholdAge(TimeValue timeValue) {
        this.flushThresholdAge = timeValue;
    }

    private void setFlushAfterMergeThresholdSize(ByteSizeValue byteSizeValue) {
        this.flushAfterMergeThresholdSize = byteSizeValue;
    }

    private void setGenerationThresholdSize(final ByteSizeValue generationThresholdSize) {
        this.generationThresholdSize = generationThresholdSize;
    }

    private void setGCDeletes(TimeValue timeValue) {
        this.gcDeletesInMillis = timeValue.getMillis();
    }

    private void setRefreshInterval(TimeValue timeValue) {
        this.refreshInterval = timeValue;
    }

    /**
     * Returns the settings for this index. These settings contain the node and index level settings where
     * settings that are specified on both index and node level are overwritten by the index settings.
     */
    public Settings getSettings() {
        return settings;
    }

    /**
     * Returns the index this settings object belongs to
     */
    public Index getIndex() {
        return index;
    }

    /**
     * Returns the indexes UUID
     */
    public String getUUID() {
        return getIndex().getUUID();
    }

    /**
     * Returns <code>true</code> if the index has a custom data path
     */
    public boolean hasCustomDataPath() {
        return Strings.isNotEmpty(customDataPath());
    }

    /**
     * Returns the customDataPath for this index, if configured. <code>""</code> o.w.
     */
    public String customDataPath() {
        return IndexMetadata.INDEX_DATA_PATH_SETTING.get(settings);
    }

    /**
     * Returns the version the index was created on.
     * @see IndexMetadata#SETTING_VERSION_CREATED
     */
    public IndexVersion getIndexVersionCreated() {
        return version;
    }

    /**
     * Returns the current node name
     */
    public String getNodeName() {
        return nodeName;
    }

    /**
     * Returns the current IndexMetadata for this index
     */
    public IndexMetadata getIndexMetadata() {
        return indexMetadata;
    }

    /**
     * Returns the number of shards this index has.
     */
    public int getNumberOfShards() {
        return indexMetadata.getNumberOfShards();
    }

    /**
     * Returns the number of replicas this index has.
     */
    public int getNumberOfReplicas() {
        return settings.getAsInt(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, null);
    }

    /**
     * "Mode" that controls which behaviors and settings an index supports.
     */
    public IndexMode getMode() {
        return mode;
    }

    /**
     * Returns the node settings. The settings returned from {@link #getSettings()} are a merged version of the
     * index settings and the node settings where node settings are overwritten by index settings.
     */
    public Settings getNodeSettings() {
        return nodeSettings;
    }

    /**
     * Whether the node this index is allocated on is stateless. Used to pick between the stateless and stateful index version gates, see
     * {@link #createdInStateful95}.
     */
    public boolean isStateless() {
        return stateless;
    }

    /**
     * Updates the settings and index metadata and notifies all registered settings consumers with the new settings iff at least one
     * setting has changed.
     *
     * @return <code>true</code> iff any setting has been updated otherwise <code>false</code>.
     */
    public synchronized boolean updateIndexMetadata(IndexMetadata indexMetadata) {
        final Settings newSettings = indexMetadata.getSettings();
        IndexVersion newIndexVersion = SETTING_INDEX_VERSION_CREATED.get(newSettings);
        if (version.equals(newIndexVersion) == false) {
            throw new IllegalArgumentException(
                "version mismatch on settings update expected: "
                    + version.toReleaseVersion()
                    + " but was: "
                    + newIndexVersion.toReleaseVersion()
            );
        }
        IndexVersion newCompatibilityVersion = IndexMetadata.SETTING_INDEX_VERSION_COMPATIBILITY.get(newSettings);
        IndexVersion compatibilityVersion = IndexMetadata.SETTING_INDEX_VERSION_COMPATIBILITY.get(settings);
        if (compatibilityVersion.equals(newCompatibilityVersion) == false) {
            throw new IllegalArgumentException(
                "compatibility version mismatch on settings update expected: "
                    + compatibilityVersion.toReleaseVersion()
                    + " but was: "
                    + newCompatibilityVersion.toReleaseVersion()
            );
        }
        final String newUUID = newSettings.get(IndexMetadata.SETTING_INDEX_UUID, IndexMetadata.INDEX_UUID_NA_VALUE);
        if (newUUID.equals(getUUID()) == false) {
            throw new IllegalArgumentException("uuid mismatch on settings update expected: " + getUUID() + " but was: " + newUUID);
        }
        final String newRestoreUUID = newSettings.get(IndexMetadata.SETTING_HISTORY_UUID, IndexMetadata.INDEX_UUID_NA_VALUE);
        final String restoreUUID = this.settings.get(IndexMetadata.SETTING_HISTORY_UUID, IndexMetadata.INDEX_UUID_NA_VALUE);
        if (newRestoreUUID.equals(restoreUUID) == false) {
            throw new IllegalArgumentException("uuid mismatch on settings update expected: " + restoreUUID + " but was: " + newRestoreUUID);
        }
        this.indexMetadata = indexMetadata;
        final Settings newIndexSettings = Settings.builder().put(nodeSettings).put(newSettings).build();
        if (same(this.settings, newIndexSettings)) {
            // nothing to update, same settings
            return false;
        }
        scopedSettings.applySettings(newSettings);
        this.settings = newIndexSettings;
        return true;
    }

    /**
     * Compare the specified settings for equality.
     *
     * @param left  the left settings
     * @param right the right settings
     * @return true if the settings are the same, otherwise false
     */
    public static boolean same(final Settings left, final Settings right) {
        if (left.equals(right)) {
            return true;
        }
        return left.getByPrefix(IndexMetadata.INDEX_SETTING_PREFIX).equals(right.getByPrefix(IndexMetadata.INDEX_SETTING_PREFIX))
            && left.getByPrefix(AbstractScopedSettings.ARCHIVED_SETTINGS_PREFIX)
                .equals(right.getByPrefix(AbstractScopedSettings.ARCHIVED_SETTINGS_PREFIX));
    }

    /**
     * Returns the translog durability for this index.
     */
    public Translog.Durability getTranslogDurability() {
        return durability;
    }

    private void setTranslogDurability(Translog.Durability durability) {
        this.durability = durability;
    }

    /**
     * Returns true if index warmers are enabled, otherwise <code>false</code>
     */
    public boolean isWarmerEnabled() {
        return warmerEnabled;
    }

    private void setEnableWarmer(boolean enableWarmer) {
        this.warmerEnabled = enableWarmer;
    }

    /**
     * Returns the translog sync interval. This is the interval in which the transaction log is asynchronously fsynced unless
     * the transaction log is fsyncing on every operations
     */
    public TimeValue getTranslogSyncInterval() {
        return syncInterval;
    }

    public void setTranslogSyncInterval(TimeValue translogSyncInterval) {
        this.syncInterval = translogSyncInterval;
    }

    /**
     * Returns this interval in which the shards of this index are asynchronously refreshed. {@code -1} means async refresh is disabled.
     */
    public TimeValue getRefreshInterval() {
        return refreshInterval;
    }

    /**
     * Only intended for stateless.
     */
    public boolean isFastRefresh() {
        return fastRefresh;
    }

    /**
     * Returns the transaction log threshold size when to forcefully flush the index and clear the transaction log.
     */
    public ByteSizeValue getFlushThresholdSize(ByteSizeValue totalDiskSpace) {
        // Never return more than 1% of the total disk space as a protection for small instances that may not have much disk space.
        long onePercentOfTotalDiskSpace = totalDiskSpace.getBytes() / 100;
        if (onePercentOfTotalDiskSpace <= ByteSizeUnit.MB.toBytes(10)) {
            // Paranoia: total disk usage should always be at least in the GBs. Make sure the translog is always allowed at least 10MB.
            onePercentOfTotalDiskSpace = ByteSizeUnit.MB.toBytes(10);
        }
        assert onePercentOfTotalDiskSpace > Translog.DEFAULT_HEADER_SIZE_IN_BYTES;
        if (onePercentOfTotalDiskSpace < flushThresholdSize.getBytes()) {
            return ByteSizeValue.of(onePercentOfTotalDiskSpace, ByteSizeUnit.BYTES);
        } else {
            return flushThresholdSize;
        }
    }

    /**
     * Returns the transaction log threshold age when to forcefully flush the index and clear the transaction log.
     */
    public TimeValue getFlushThresholdAge() {
        return flushThresholdAge;
    }

    /**
     * Returns the merge threshold size when to forcefully flush the index and free resources.
     */
    public ByteSizeValue getFlushAfterMergeThresholdSize() {
        return flushAfterMergeThresholdSize;
    }

    /**
     * Returns the generation threshold size. As sequence numbers can cause multiple generations to
     * be preserved for rollback purposes, we want to keep the size of individual generations from
     * growing too large to avoid excessive disk space consumption. Therefore, the translog is
     * automatically rolled to a new generation when the current generation exceeds this generation
     * threshold size.
     *
     * @return the generation threshold size
     */
    public ByteSizeValue getGenerationThresholdSize() {
        return generationThresholdSize;
    }

    /**
     * Returns the {@link MergeSchedulerConfig}
     */
    public MergeSchedulerConfig getMergeSchedulerConfig() {
        return mergeSchedulerConfig;
    }

    /**
     * Logs when an applied {@code max_thread_count} was clamped to {@code max_merge_count}.
     * Call only from paths that own a live index (create or a real settings update), not from
     * throwaway {@link IndexSettings} constructions used for validation.
     */
    public void warnIfMergeSchedulerMaxThreadCountClamped() {
        mergeSchedulerConfig.warnIfMaxThreadCountClamped(logger);
    }

    /**
     * Returns the max result window for search requests, describing the maximum value of from + size on a query.
     */
    public int getMaxResultWindow() {
        return this.maxResultWindow;
    }

    private void setMaxResultWindow(int maxResultWindow) {
        this.maxResultWindow = maxResultWindow;
    }

    /**
     * Returns the max result window for an individual inner hit definition or top hits aggregation.
     */
    public int getMaxInnerResultWindow() {
        return maxInnerResultWindow;
    }

    private void setMaxInnerResultWindow(int maxInnerResultWindow) {
        this.maxInnerResultWindow = maxInnerResultWindow;
    }

    /**
     * Returns the maximum rescore window for search requests.
     */
    public int getMaxRescoreWindow() {
        return maxRescoreWindow;
    }

    private void setMaxRescoreWindow(int maxRescoreWindow) {
        this.maxRescoreWindow = maxRescoreWindow;
    }

    /**
     * Returns the maximum number of allowed docvalue_fields to retrieve in a search request
     */
    public int getMaxDocvalueFields() {
        return this.maxDocvalueFields;
    }

    private void setMaxDocvalueFields(int maxDocvalueFields) {
        this.maxDocvalueFields = maxDocvalueFields;
    }

    /**
     * Returns the maximum number of tokens that can be produced
     */
    public int getMaxTokenCount() {
        return maxTokenCount;
    }

    private void setMaxTokenCount(int maxTokenCount) {
        this.maxTokenCount = maxTokenCount;
    }

    /** Returns the {@code index.analyze.max_char_count} limit for this index. */
    public int getMaxAnalyzeCharCount() {
        return maxAnalyzeCharCount;
    }

    private void setMaxAnalyzeCharCount(int maxAnalyzeCharCount) {
        this.maxAnalyzeCharCount = maxAnalyzeCharCount;
    }

    /**
     * Returns the maximum allowed difference between max and min length of ngram
     */
    public int getMaxNgramDiff() {
        return this.maxNgramDiff;
    }

    private void setMaxNgramDiff(int maxNgramDiff) {
        this.maxNgramDiff = maxNgramDiff;
    }

    /**
     * Returns the maximum allowed difference between max and min shingle_size
     */
    public int getMaxShingleDiff() {
        return this.maxShingleDiff;
    }

    private void setMaxShingleDiff(int maxShingleDiff) {
        this.maxShingleDiff = maxShingleDiff;
    }

    /**
     *  Returns the maximum number of chars that will be analyzed in a highlight request
     */
    public int getHighlightMaxAnalyzedOffset() {
        return this.maxAnalyzedOffset;
    }

    private void setHighlightMaxAnalyzedOffset(int maxAnalyzedOffset) {
        this.maxAnalyzedOffset = maxAnalyzedOffset;
    }

    /**
     *  Returns the maximum number of fragments a highlight request may ask for
     */
    public int getHighlightMaxNumberOfFragments() {
        return this.maxNumberOfFragments;
    }

    private void setHighlightMaxNumberOfFragments(int maxNumberOfFragments) {
        this.maxNumberOfFragments = maxNumberOfFragments;
    }

    public boolean isWeightMatchesEnabled() {
        return this.weightMatchesEnabled;
    }

    private void setWeightMatchesEnabled(boolean value) {
        this.weightMatchesEnabled = value;
    }

    /**
     *  Returns the maximum number of terms that can be used in a Terms Query request
     */
    public int getMaxTermsCount() {
        return this.maxTermsCount;
    }

    private void setMaxTermsCount(int maxTermsCount) {
        this.maxTermsCount = maxTermsCount;
    }

    /**
     * Returns the maximum number of allowed script_fields to retrieve in a search request
     */
    public int getMaxScriptFields() {
        return this.maxScriptFields;
    }

    private void setMaxScriptFields(int maxScriptFields) {
        this.maxScriptFields = maxScriptFields;
    }

    /**
     * Returns the GC deletes cycle in milliseconds.
     */
    public long getGcDeletesInMillis() {
        return gcDeletesInMillis;
    }

    /**
     * Returns the merge policy that should be used for this index.
     */
    public MergePolicy getMergePolicy(boolean isTimeBasedIndex) {
        return mergePolicyConfig.getMergePolicy(isTimeBasedIndex);
    }

    public <T> T getValue(Setting<T> setting) {
        return scopedSettings.get(setting);
    }

    /**
     * The maximum number of refresh listeners allows on this shard.
     */
    public int getMaxRefreshListeners() {
        return maxRefreshListeners;
    }

    private void setMaxRefreshListeners(int maxRefreshListeners) {
        this.maxRefreshListeners = maxRefreshListeners;
    }

    /**
     * The maximum number of slices allowed in a scroll request.
     */
    public int getMaxSlicesPerScroll() {
        return maxSlicesPerScroll;
    }

    private void setMaxSlicesPerScroll(int value) {
        this.maxSlicesPerScroll = value;
    }

    /**
     * The maximum length of regex string allowed in a regexp query.
     */
    public int getMaxRegexLength() {
        return maxRegexLength;
    }

    private void setMaxRegexLength(int maxRegexLength) {
        this.maxRegexLength = maxRegexLength;
    }

    /**
     * Returns the index sort config that should be used for this index.
     */
    public IndexSortConfig getIndexSortConfig() {
        return indexSortConfig.get();
    }

    public IndexScopedSettings getScopedSettings() {
        return scopedSettings;
    }

    /**
     * Returns true iff the refresh setting exists or in other words is explicitly set.
     */
    public boolean isExplicitRefresh() {
        return INDEX_REFRESH_INTERVAL_SETTING.exists(settings);
    }

    /**
     * Returns the time that an index shard becomes search idle unless it's accessed in between
     */
    public TimeValue getSearchIdleAfter() {
        return searchIdleAfter;
    }

    public String getDefaultPipeline() {
        return defaultPipeline;
    }

    public void setDefaultPipeline(String defaultPipeline) {
        this.defaultPipeline = defaultPipeline;
    }

    public String getRequiredPipeline() {
        return requiredPipeline;
    }

    public void setRequiredPipeline(final String requiredPipeline) {
        this.requiredPipeline = requiredPipeline;
    }

    /**
     * Returns <code>true</code> if soft-delete is enabled.
     */
    public boolean isSoftDeleteEnabled() {
        return softDeleteEnabled;
    }

    private void setSoftDeleteRetentionOperations(long ops) {
        this.softDeleteRetentionOperations = ops;
    }

    /**
     * Returns the number of extra operations (i.e. soft-deleted documents) to be kept for recoveries and history purpose.
     */
    public long getSoftDeleteRetentionOperations() {
        return this.softDeleteRetentionOperations;
    }

    public long getMappingNestedFieldsLimit() {
        return mappingNestedFieldsLimit;
    }

    private void setMappingNestedFieldsLimit(long value) {
        this.mappingNestedFieldsLimit = value;
    }

    public long getMappingNestedParentsLimit() {
        return mappingNestedParentsLimit;
    }

    private void setMappingNestedParentsLimit(long value) {
        this.mappingNestedParentsLimit = value;
    }

    public long getMappingNestedDocsLimit() {
        return mappingNestedDocsLimit;
    }

    private void setMappingNestedDocsLimit(long value) {
        this.mappingNestedDocsLimit = value;
    }

    public long getMappingArrayObjectsLimit() {
        return mappingArrayObjectsLimit;
    }

    private void setMappingArrayObjectsLimit(long value) {
        this.mappingArrayObjectsLimit = value;
    }

    public long getMappingTotalFieldsLimit() {
        return mappingTotalFieldsLimit;
    }

    private void setMappingTotalFieldsLimit(long value) {
        this.mappingTotalFieldsLimit = value;
    }

    private void setIgnoreDynamicFieldsBeyondLimit(boolean ignoreDynamicFieldsBeyondLimit) {
        this.ignoreDynamicFieldsBeyondLimit = ignoreDynamicFieldsBeyondLimit;
    }

    private void setIgnoreDynamicFieldNamesBeyondLimit(boolean ignoreDynamicFieldNamesBeyondLimit) {
        this.ignoreDynamicFieldNamesBeyondLimit = ignoreDynamicFieldNamesBeyondLimit;
    }

    public boolean isIgnoreDynamicFieldsBeyondLimit() {
        return ignoreDynamicFieldsBeyondLimit;
    }

    private boolean resolveCombineDynamicMappingUpdates(Settings indexSettings) {
        if (INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.exists(indexSettings)) {
            return INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.get(indexSettings);
        }
        return isCombineDynamicMappingUpdatesEnabledByDefault(nodeSettings);
    }

    public boolean isCombineDynamicMappingUpdates() {
        return combineDynamicMappingUpdates;
    }

    public boolean isIgnoreDynamicFieldNamesBeyondLimit() {
        return ignoreDynamicFieldNamesBeyondLimit;
    }

    public long getMappingDepthLimit() {
        return mappingDepthLimit;
    }

    private void setMappingDepthLimit(long value) {
        this.mappingDepthLimit = value;
    }

    public long getMappingFieldNameLengthLimit() {
        return mappingFieldNameLengthLimit;
    }

    private void setMappingFieldNameLengthLimit(long value) {
        this.mappingFieldNameLengthLimit = value;
    }

    public long getMappingDimensionFieldsLimit() {
        return mappingDimensionFieldsLimit;
    }

    private void setMappingDimensionFieldsLimit(long value) {
        this.mappingDimensionFieldsLimit = value;
    }

    public boolean getSkipIgnoredSourceWrite() {
        return skipIgnoredSourceWrite;
    }

    private void setSkipIgnoredSourceWrite(boolean value) {
        this.skipIgnoredSourceWrite = value;
    }

    public boolean getSkipIgnoredSourceRead() {
        return skipIgnoredSourceRead;
    }

    private void setSkipIgnoredSourceRead(boolean value) {
        this.skipIgnoredSourceRead = value;
    }

    public SourceFieldMapper.Mode getIndexMappingSourceMode() {
        return indexMappingSourceMode;
    }

    public IgnoredSourceFieldMapper.IgnoredSourceFormat getIgnoredSourceFormat() {
        if (getIndexMappingSourceMode() == SourceFieldMapper.Mode.SYNTHETIC) {
            return IgnoredSourceFieldMapper.ignoredSourceFormat(this);
        } else {
            return IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE;
        }
    }

    /**
     * @return Whether recovery source should be enabled if needed.
     *         Note that this is a node setting, and this setting is not sourced from index settings.
     */
    public boolean isRecoverySourceEnabled() {
        return recoverySourceEnabled;
    }

    /**
     * @return Whether recovery source should always be bypassed in favor of using synthetic source.
     */
    public boolean isRecoverySourceSyntheticEnabled() {
        return recoverySourceSyntheticEnabled;
    }

    public int getIgnoreAbove() {
        return ignoreAbove;
    }

    public int getNonIndexedFieldMaxValueLength() {
        return nonIndexedFieldMaxValueLength;
    }

    /**
     * Byte limit for one keyword or flattened value. Lucene enforces {@link IndexWriter#MAX_TERM_LENGTH} only in the inverted
     * index and in sorted-set doc values. Other values get {@link #NON_INDEXED_FIELD_MAX_VALUE_LENGTH_SETTING} in columnar index
     * modes, and {@link IndexWriter#MAX_TERM_LENGTH} in all other index modes.
     */
    public int maxValueLength(boolean useLuceneMaxTermLength) {
        return useLuceneMaxTermLength || mode.isStrictColumnar() == false ? IndexWriter.MAX_TERM_LENGTH : nonIndexedFieldMaxValueLength;
    }

    public boolean useDocValuesSkipper() {
        return useDocValuesSkipper;
    }

    // Necessary because we accidentally made host.name use skippers before the feature flag was
    // removed in serverless
    public boolean useDocValuesSkipperForHostName() {
        return useDocValuesSkipperForHostname;
    }

    /**
     * @return Whether the index is a time-series index that use synthetic ids.
     */
    public boolean useTimeSeriesSyntheticId() {
        return useTimeSeriesSyntheticId;
    }

    public SyntheticIdBloomFilterSettings syntheticIdBloomFilterSettings() {
        return syntheticIdBloomFilterSettings;
    }

    /**
     * @return Whether the time series doc value format should be used.
     */
    public boolean useTimeSeriesDocValuesFormat() {
        return useTimeSeriesDocValuesFormat;
    }

    /**
     * @return Whether the time series doc value format with large numeric block size should be used.
     */
    public boolean isUseTimeSeriesDocValuesFormatLargeNumericBlockSize() {
        return useTimeSeriesDocValuesFormatLargeNumericBlockSize;
    }

    /**
     * Checks if the time series DocValues format is configured to use a large binary block size.
     *
     * @return {@code true} if the time series DocValues format is using a large binary block size;
     *         {@code false} otherwise.
     */
    public boolean isUseTimeSeriesDocValuesFormatLargeBinaryBlockSize() {
        return useTimeSeriesDocValuesFormatLargeBinaryBlockSize;
    }

    /**
     * Checks if this index uses the ES95 TSDB doc values codec, as resolved from
     * {@link #TIME_SERIES_ES95_CODEC_ENABLED_SETTING}.
     *
     * @return {@code true} if the index uses ES95; {@code false} otherwise.
     */
    public boolean isTimeSeriesEs95CodecEnabled() {
        return timeSeriesEs95CodecEnabled;
    }

    /**
     * @return whether the numeric fields of this index that support it write their doc values as one binary payload per
     *         document, in the order the values were written, rather than as {@code SORTED_NUMERIC}; resolved from
     *         {@link #BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING}, and always {@code false} while the feature flag is off
     */
    public boolean useBinaryNumericDocValues() {
        return binaryNumericDocValues;
    }

    /**
     * @return whether this index can write Bloom filters in its string columns at all: it is strict columnar, was created on or
     *         after {@link IndexVersions#COLUMNAR_MEMBERSHIP_FILTER}, and runs with the {@code columnar_membership_filter} feature flag
     */
    public boolean columnarMembershipFilterSupported() {
        return columnarMembershipFilterSupported;
    }

    /**
     * @return the bits a value spends in a string column's Bloom filters when the field does not choose, or zero for an index
     *         that writes none by default: one that does not support them, or that turns them off
     */
    public int columnarMembershipFilterBitsPerValue() {
        return columnarMembershipFilterBitsPerValue(null);
    }

    /**
     * @param fieldChoice the {@code bloom_filter} mapping parameter of the field, or {@code null} when it is not set, which leaves
     *                    the choice to the index setting
     * @return the bits a value spends in the field's Bloom filters, or zero for a field that writes none
     */
    public int columnarMembershipFilterBitsPerValue(@Nullable Boolean fieldChoice) {
        final boolean enabled = fieldChoice != null ? fieldChoice : columnarMembershipFilterEnabled;
        return columnarMembershipFilterSupported && enabled ? columnarMembershipFilterBitsPerValue : 0;
    }

    /**
     * @return Whether the ES 8.12 postings format should be used.
     */
    public boolean useEs812PostingsFormat() {
        return useEs812PostingsFormat;
    }

    public boolean isIndexDisabledByDefault() {
        return indexDisabledByDefault;
    }

    public boolean isUseColumnarIdByDefault() {
        return useColumnarIdByDefault;
    }

    /**
     * Returns <code>true</code> if request cache is enabled.
     */
    public boolean isRequestCacheEnabled() {
        return requestCacheEnabled;
    }

    private void setRequestCacheEnabled(boolean requestCacheEnabled) {
        this.requestCacheEnabled = requestCacheEnabled;
    }

    /**
     * The bounds for {@code @timestamp} on this index or
     * {@code null} if there are no bounds.
     */
    public TimestampBounds getTimestampBounds() {
        return timestampBounds;
    }

    /**
     * The way that documents are routed on the coordinating
     * node when being sent to shards of this index.
     */
    public IndexRouting getIndexRouting() {
        return indexRouting;
    }

    /**
     * The heuristic to utilize when executing filtered search on vectors indexed
     * in HNSW format.
     */
    public DenseVectorFieldMapper.FilterHeuristic getHnswFilterHeuristic() {
        return this.hnswFilterHeuristic;
    }

    private void setHnswFilterHeuristic(DenseVectorFieldMapper.FilterHeuristic heuristic) {
        this.hnswFilterHeuristic = heuristic;
    }

    public boolean getHnswEarlyTermination() {
        return this.earlyTermination;
    }

    private void setHnswEarlyTermination(boolean earlyTermination) {
        this.earlyTermination = earlyTermination;
    }

    public float getPostFilterSelectivityThreshold() {
        return this.postFilterSelectivityThreshold;
    }

    private void setPostFilterSelectivityThreshold(float postFilterSelectivityThreshold) {
        this.postFilterSelectivityThreshold = postFilterSelectivityThreshold;
    }

    public SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions() {
        return seqNoIndexOptions;
    }

    /**
     * @return is intra-merge parallelism enabled for this index
     */
    public boolean isIntraMergeParallelismEnabled() {
        return this.intraMergeParallelismEnabled;
    }

    private void setIntraMergeParallelismEnabled(boolean enabled) {
        this.intraMergeParallelismEnabled = enabled;
    }

    public boolean sequenceNumbersDisabled() {
        return disableSequenceNumbers;
    }

    private void setDynamicStringsAutoText(boolean enabled) {
        this.dynamicStringsAutoText = enabled;
    }

    /**
     * Returns <code>true</code> if dynamically mapped strings should be mapped with a keyword subfield.
     */
    public boolean getDynamicStringsAutoText() {
        return dynamicStringsAutoText;
    }

    private void setDynamicStringsAutoKeywordSubfield(boolean enabled) {
        this.dynamicStringsAutoKeywordSubfield = enabled;
    }

    /**
     * Returns <code>true</code> if a dynamically mapped {@code text} field should get an automatic {@code .keyword}
     * multi-field. Only meaningful when {@link #getDynamicStringsAutoText()} is enabled.
     */
    public boolean getDynamicStringsAutoKeywordSubfield() {
        return dynamicStringsAutoKeywordSubfield;
    }
}
