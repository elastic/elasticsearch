/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.cluster.metadata;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverConfiguration;
import org.elasticsearch.action.admin.indices.rollover.RolloverInfo;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.Diff;
import org.elasticsearch.cluster.SimpleDiffable;
import org.elasticsearch.cluster.metadata.DataStreamLifecycle.DownsamplingRound;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateFormatters;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.FixForMultiProject;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettingProviders;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.metadata.ComposableIndexTemplate.EMPTY_MAPPINGS;
import static org.elasticsearch.cluster.metadata.MetadataCreateDataStreamService.lookupTemplateForDataStream;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.collectV2Mappings;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.elasticsearch.index.IndexSettings.LIFECYCLE_ORIGINATION_DATE;
import static org.elasticsearch.index.IndexSettings.PREFER_ILM_SETTING;

public final class DataStream implements SimpleDiffable<DataStream>, ToXContentObject, IndexAbstraction {

    /**
     * Cluster feature that gates {@code BulkOperation}'s use of this action. Guards against calling this action on an old master that
     * does not have it registered, which would happen during a rolling upgrade.
     */
    public static final NodeFeature TIME_SERIES_PAST_INDEX_CREATION_FEATURE = new NodeFeature(
        "data_stream.time_series.past_index_creation"
    );
    private static final Logger LOGGER = LogManager.getLogger(DataStream.class);

    private static final TransportVersion SETTINGS_IN_DATA_STREAMS = TransportVersion.fromName("settings_in_data_streams");
    private static final TransportVersion MAPPINGS_IN_DATA_STREAMS = TransportVersion.fromName("mappings_in_data_streams");

    public static final NodeFeature DATA_STREAM_FAILURE_STORE_FEATURE = new NodeFeature("data_stream.failure_store");

    public static final String BACKING_INDEX_PREFIX = ".ds-";
    public static final String FAILURE_STORE_PREFIX = ".fs-";
    public static final DateFormatter DATE_FORMATTER = DateFormatter.forPattern("uuuu.MM.dd");
    public static final String TIMESTAMP_FIELD_NAME = "@timestamp";
    public static final String TYPE = "type";
    public static final String DATASET = "dataset";
    public static final String NAMESPACE = "namespace";

    private static final int MAX_LENGTH = 100;
    private static final String REPLACEMENT = "_";
    private static final Pattern DISALLOWED_IN_TYPE = Pattern.compile("[\\\\/*?\"<>| ,#:-]");
    private static final Pattern DISALLOWED_IN_DATASET = Pattern.compile("[\\\\/*?\"<>| ,#:-]");
    private static final Pattern DISALLOWED_IN_NAMESPACE = Pattern.compile("[\\\\/*?\"<>| ,#:]");

    public static String sanitizeType(String type) {
        return sanitizeDataStreamField(type, DISALLOWED_IN_TYPE);
    }

    public static String sanitizeDataset(String dataset) {
        return sanitizeDataStreamField(dataset, DISALLOWED_IN_DATASET);
    }

    /**
     * Validates that the provided dataset value is already in its canonical form.
     * <p>
     * This method validates and does not sanitize.
     *
     * @param dataset the dataset value to validate
     * @throws IllegalArgumentException if the value contains disallowed characters
     */
    public static void validateDataset(String dataset) {
        validateDataStreamField(DATASET, dataset, DataStream::sanitizeDataset, DISALLOWED_IN_DATASET);
    }

    public static String sanitizeNamespace(String namespace) {
        return sanitizeDataStreamField(namespace, DISALLOWED_IN_NAMESPACE);
    }

    /**
     * Validates that the provided namespace value is already in its canonical form.
     * <p>
     * This method validates and does not sanitize.
     *
     * @param namespace the namespace value to validate
     * @throws IllegalArgumentException if the value contains disallowed characters
     */
    public static void validateNamespace(String namespace) {
        validateDataStreamField(NAMESPACE, namespace, DataStream::sanitizeNamespace, DISALLOWED_IN_NAMESPACE);
    }

    private static void validateDataStreamField(
        String fieldName,
        String value,
        Function<String, String> sanitizer,
        Pattern disallowedCharactersPattern
    ) {
        if (Objects.equals(sanitizer.apply(value), value) == false) {
            throw new IllegalArgumentException(
                "data stream "
                    + fieldName
                    + " '"
                    + value
                    + "' contains disallowed characters, must conform to regex "
                    + disallowedCharactersPattern.pattern()
            );
        }
    }

    private static String sanitizeDataStreamField(String s, Pattern disallowedInDataset) {
        if (s == null) {
            return null;
        }
        s = s.toLowerCase(Locale.ROOT);
        s = s.substring(0, Math.min(s.length(), MAX_LENGTH));
        return disallowedInDataset.matcher(s).replaceAll(REPLACEMENT);
    }

    // Timeseries indices' leaf readers should be sorted by desc order of their timestamp field, as it allows search time optimizations
    public static final Comparator<LeafReader> TIMESERIES_LEAF_READERS_SORTER = Comparator.comparingLong((LeafReader r) -> {
        try {
            FieldInfo info = r.getFieldInfos().fieldInfo(TIMESTAMP_FIELD_NAME);
            if (info != null && info.docValuesSkipIndexType() == DocValuesSkipIndexType.RANGE) {
                DocValuesSkipper skipper = r.getDocValuesSkipper(TIMESTAMP_FIELD_NAME);
                return skipper.maxValue();
            }

            PointValues points = r.getPointValues(TIMESTAMP_FIELD_NAME);
            if (points != null) {
                byte[] sortValue = points.getMaxPackedValue();
                return LongPoint.decodeDimension(sortValue, 0);
            } else {
                // As we apply this segment sorter to any timeseries indices,
                // we don't have a guarantee that all docs contain @timestamp field.
                // Some segments may have all docs without @timestamp field, in this
                // case they will be sorted last.
                return Long.MIN_VALUE;
            }
        } catch (IOException e) {
            throw new ElasticsearchException("Can't access [" + TIMESTAMP_FIELD_NAME + "] field for the index!", e);
        }
    }).reversed();

    private final LongSupplier timeProvider;
    private final String name;
    private final long generation;
    @Nullable
    private final Map<String, Object> metadata;
    private final Settings settings;
    private final CompressedXContent mappings; // always stored with json content type
    private final boolean hidden;
    private final boolean replicated;
    private final boolean system;
    private final boolean allowCustomRouting;
    @Nullable
    private final IndexMode indexMode;
    @Nullable
    private final DataStreamLifecycle lifecycle;
    private final DataStreamOptions dataStreamOptions;

    private final DataStreamIndices backingIndices;
    private final DataStreamIndices failureIndices;

    // visible for testing
    public DataStream(
        String name,
        List<Index> indices,
        long generation,
        Map<String, Object> metadata,
        boolean hidden,
        boolean replicated,
        boolean system,
        boolean allowCustomRouting,
        IndexMode indexMode,
        DataStreamLifecycle lifecycle,
        @Nullable DataStreamOptions dataStreamOptions,
        List<Index> failureIndices,
        boolean rolloverOnWrite,
        @Nullable DataStreamAutoShardingEvent autoShardingEvent
    ) {
        this(
            name,
            indices,
            generation,
            metadata,
            Settings.EMPTY,
            EMPTY_MAPPINGS,
            hidden,
            replicated,
            system,
            allowCustomRouting,
            indexMode,
            lifecycle,
            dataStreamOptions,
            failureIndices,
            rolloverOnWrite,
            autoShardingEvent
        );
    }

    // visible for testing
    public DataStream(
        String name,
        List<Index> indices,
        long generation,
        Map<String, Object> metadata,
        Settings settings,
        CompressedXContent mappings,
        boolean hidden,
        boolean replicated,
        boolean system,
        boolean allowCustomRouting,
        IndexMode indexMode,
        DataStreamLifecycle lifecycle,
        @Nullable DataStreamOptions dataStreamOptions,
        List<Index> failureIndices,
        boolean rolloverOnWrite,
        @Nullable DataStreamAutoShardingEvent autoShardingEvent
    ) {
        this(
            name,
            generation,
            metadata,
            settings,
            mappings,
            hidden,
            replicated,
            system,
            System::currentTimeMillis,
            allowCustomRouting,
            indexMode,
            lifecycle,
            dataStreamOptions,
            new DataStreamIndices(BACKING_INDEX_PREFIX, List.copyOf(indices), rolloverOnWrite, autoShardingEvent),
            new DataStreamIndices(
                FAILURE_STORE_PREFIX,
                List.copyOf(failureIndices),
                (replicated == false && failureIndices.isEmpty()),
                null
            )
        );
    }

    DataStream(
        String name,
        long generation,
        Map<String, Object> metadata,
        Settings settings,
        CompressedXContent mappings,
        boolean hidden,
        boolean replicated,
        boolean system,
        LongSupplier timeProvider,
        boolean allowCustomRouting,
        IndexMode indexMode,
        DataStreamLifecycle lifecycle,
        DataStreamOptions dataStreamOptions,
        DataStreamIndices backingIndices,
        DataStreamIndices failureIndices
    ) {
        this.name = name;
        this.generation = generation;
        this.metadata = metadata;
        this.settings = Objects.requireNonNull(settings);
        this.mappings = Objects.requireNonNull(mappings);
        assert system == false || hidden; // system indices must be hidden
        this.hidden = hidden;
        this.replicated = replicated;
        this.timeProvider = timeProvider;
        this.system = system;
        this.allowCustomRouting = allowCustomRouting;
        this.indexMode = indexMode;
        assert lifecycle == null || lifecycle.targetsFailureStore() == false : "Invalid lifecycle type for data lifecycle";

        this.lifecycle = lifecycle;
        this.dataStreamOptions = dataStreamOptions == null ? DataStreamOptions.EMPTY : dataStreamOptions;
        assert backingIndices.indices.isEmpty() == false;
        assert replicated == false || (backingIndices.rolloverOnWrite == false && failureIndices.rolloverOnWrite == false)
            : "replicated data streams cannot be marked for lazy rollover";
        this.backingIndices = backingIndices;
        this.failureIndices = failureIndices;
    }

    public static DataStream read(StreamInput in) throws IOException {
        var name = readName(in);
        var backingIndicesBuilder = DataStreamIndices.backingIndicesBuilder(readIndices(in));
        var generation = in.readVLong();
        var metadata = in.readGenericMap();
        var hidden = in.readBoolean();
        var replicated = in.readBoolean();
        var system = in.readBoolean();
        var allowCustomRouting = in.readBoolean();
        var indexMode = in.readOptionalEnum(IndexMode.class);
        var lifecycle = in.readOptionalWriteable(DataStreamLifecycle::new);
        var failureIndices = readIndices(in);
        var failureIndicesBuilder = DataStreamIndices.failureIndicesBuilder(failureIndices);
        backingIndicesBuilder.setRolloverOnWrite(in.readBoolean());
        backingIndicesBuilder.setAutoShardingEvent(in.readOptionalWriteable(DataStreamAutoShardingEvent::new));
        // Read the rollover on write flag from the stream, but force it on if the failure indices are empty and we're not replicating
        boolean failureStoreRolloverOnWrite = in.readBoolean() || (replicated == false && failureIndices.isEmpty());
        failureIndicesBuilder.setRolloverOnWrite(failureStoreRolloverOnWrite)
            .setAutoShardingEvent(in.readOptionalWriteable(DataStreamAutoShardingEvent::new));
        DataStreamOptions dataStreamOptions = in.readOptionalWriteable(DataStreamOptions::read);
        final Settings settings;
        if (in.getTransportVersion().supports(SETTINGS_IN_DATA_STREAMS)) {
            settings = Settings.readSettingsFromStream(in);
        } else {
            settings = Settings.EMPTY;
        }
        CompressedXContent mappings;
        if (in.getTransportVersion().supports(MAPPINGS_IN_DATA_STREAMS)) {
            mappings = CompressedXContent.readCompressedString(in);
        } else {
            mappings = EMPTY_MAPPINGS;
        }
        return new DataStream(
            name,
            generation,
            metadata,
            settings,
            mappings,
            hidden,
            replicated,
            system,
            System::currentTimeMillis,
            allowCustomRouting,
            indexMode,
            lifecycle,
            dataStreamOptions,
            backingIndicesBuilder.build(),
            failureIndicesBuilder.build()
        );
    }

    @Override
    public Type getType() {
        return Type.DATA_STREAM;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public boolean isDataStreamRelated() {
        return true;
    }

    @Override
    public List<Index> getIndices() {
        return backingIndices.indices;
    }

    @Override
    public List<Index> getFailureIndices(ProjectMetadata ignored) {
        return failureIndices.indices;
    }

    public List<Index> getFailureIndices() {
        return failureIndices.indices;
    }

    public long getGeneration() {
        return generation;
    }

    @Override
    public Index getWriteIndex() {
        return backingIndices.getWriteIndex();
    }

    /**
     * @param metadata is not necessary for data streams
     * @return the write failure index if the failure store is enabled and there is already at least one failure, null otherwise
     */
    @Override
    public Index getWriteFailureIndex(ProjectMetadata metadata) {
        return getWriteFailureIndex();
    }

    /**
     * @return the write failure index if the failure store is enabled and there is already at least one failure, null otherwise
     */
    @Nullable
    public Index getWriteFailureIndex() {
        return failureIndices.indices.isEmpty() ? null : failureIndices.getWriteIndex();
    }

    /**
     * Returns true if the index name provided belongs to a failure store index.
     */
    public boolean isFailureStoreIndex(String indexName) {
        return failureIndices.containsIndex(indexName);
    }

    /**
     * Returns true if the index name provided belongs to this data stream.
     */
    public boolean containsIndex(String indexName) {
        return backingIndices.containsIndex(indexName) || failureIndices.containsIndex(indexName);
    }

    public DataStreamOptions getDataStreamOptions() {
        return dataStreamOptions;
    }

    public boolean rolloverOnWrite() {
        return backingIndices.rolloverOnWrite;
    }

    public ComposableIndexTemplate getEffectiveIndexTemplate(ProjectMetadata projectMetadata) throws IOException {
        return getMatchingIndexTemplate(projectMetadata).mergeSettings(settings).mergeMappings(mappings);
    }

    /**
     * Returns the mappings that would be used to create the write index if this data stream were rolled over right now. This includes
     * the mapping overrides on this data stream, the mapping from the matching composable template, and the mappings from all component
     * templates in the matching composable template.
     * @param projectMetadata
     * @param indicesService  Used in the logic that merges all mappings together into one mapping
     * @param indexSettingProviders Used to resolve the index mode of the next write index, as on rollover
     * @return A JSON CompressedXContent representation of the effective mappings of this data stream
     * @throws IOException
     */
    public CompressedXContent getEffectiveMappings(
        ProjectMetadata projectMetadata,
        IndicesService indicesService,
        IndexSettingProviders indexSettingProviders
    ) throws IOException {
        return getEffectiveMappings(
            projectMetadata,
            getMatchingIndexTemplate(projectMetadata),
            mappings,
            this,
            indicesService,
            indexSettingProviders
        );
    }

    /**
     * Returns the template the next backing index of {@code dataStream} is created from on rollover.
     * <p>
     * {@code index.slice.enabled} is final per index, and a data stream mixing indices with and without slices breaks slice writes
     * and searches. So when the template disagrees with the write index, the next backing index keeps the write index's value and
     * its routing requirement, which slices tie to {@code allow_custom_routing}.
     * <p>
     * Slice indices also reject {@code index.routing_partition_size} above 1, but a template stored before that rejection can still
     * combine the two. So when the write index has slices, the next backing index uses a routing partition size of 1, or rollover
     * would fail to create it.
     */
    public static ComposableIndexTemplate templateForNextBackingIndex(
        ProjectMetadata projectMetadata,
        DataStream dataStream,
        ComposableIndexTemplate template
    ) {
        if (dataStream.isSystem() || dataStream.getIndices().isEmpty() || template.getDataStreamTemplate() == null) {
            return template;
        }
        final IndexMetadata writeIndexMetadata = projectMetadata.index(dataStream.getWriteIndex());
        if (writeIndexMetadata == null) {
            return template;
        }
        final boolean writeIndexSliceEnabled = IndexSettings.SLICE_ENABLED.get(writeIndexMetadata.getSettings());
        final Settings templateSettings = MetadataIndexTemplateService.resolveSettings(template, projectMetadata.componentTemplates());
        final boolean templateSliceEnabled = templateSliceEnabled(templateSettings);
        final boolean overrideSlice = writeIndexSliceEnabled != templateSliceEnabled;
        final boolean overridePartitionSize = writeIndexSliceEnabled
            && IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(templateSettings) > 1;
        if (overrideSlice == false && overridePartitionSize == false) {
            return template;
        }
        final Settings.Builder overrides = Settings.builder();
        if (overrideSlice) {
            overrides.put(IndexSettings.SLICE_ENABLED.getKey(), writeIndexSliceEnabled);
        }
        if (overridePartitionSize) {
            overrides.put(IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.getKey(), 1);
        }
        final ComposableIndexTemplate merged = template.mergeSettings(overrides.build());
        if (overrideSlice == false) {
            return merged;
        }
        final boolean writeIndexRequiresRouting = writeIndexMetadata.isRoutingRequired();
        final ComposableIndexTemplate.DataStreamTemplate dataStreamTemplate = template.getDataStreamTemplate();
        return merged.toBuilder()
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate(dataStreamTemplate.isHidden(), writeIndexRequiresRouting))
            .build();
    }

    /**
     * Returns {@code index.slice.enabled} from resolved template settings. The setting's validator would reject a stored template that
     * combines slices with a routing partition size above 1, so the value is read without it.
     */
    public static boolean templateSliceEnabled(Settings templateSettings) {
        return templateSettings.getAsBoolean(IndexSettings.SLICE_ENABLED.getKey(), IndexSettings.SLICE_ENABLED.getDefault(Settings.EMPTY));
    }

    /**
     * Returns the mappings that would be used to create the write index if a data stream with composableTemplate and mappingsOverrides were
     * rolled over right now. This includes the mapping overrides, the mapping from the composable template, and the mappings from all
     * component templates in the composable template.
     * @param projectMetadata
     * @param composableTemplate The composable template that matches the data stream's name
     * @param mappingsOverrides  The mapping overrides to be applied
     * @param dataStream The data stream whose next backing index supplies the settings and mappings for validation.
     * @param indicesService
     * @param indexSettingProviders Used to resolve the index mode of the next write index, as on rollover
     * @return A JSON CompressedXContent representation of the effective mappings for the composableTemplate plus mappingsOverrides
     * @throws IOException
     */
    @SuppressWarnings("unchecked")
    public static CompressedXContent getEffectiveMappings(
        ProjectMetadata projectMetadata,
        ComposableIndexTemplate composableTemplate,
        CompressedXContent mappingsOverrides,
        DataStream dataStream,
        IndicesService indicesService,
        IndexSettingProviders indexSettingProviders
    ) throws IOException {
        // validate against what rollover will create
        ComposableIndexTemplate mergedTemplate = templateForNextBackingIndex(projectMetadata, dataStream, composableTemplate).mergeMappings(
            mappingsOverrides
        );
        final String requestMappings = null; // We are not using any request mappings
        final NamedXContentRegistry xContentRegistry = null; // This is only used to parse requestMappings if they are not null
        // A migrated write index can have a regular index name, which would skip the generated data stream mappings.
        final String nextBackingIndexName = dataStream.unsafeNextWriteIndexAndGeneration(projectMetadata, dataStream.backingIndices).v1();
        final List<CompressedXContent> mappings = collectV2Mappings(
            requestMappings,
            projectMetadata,
            mergedTemplate,
            xContentRegistry,
            nextBackingIndexName
        );

        // Mapping validation depends on the index settings, ex. the index mode, so the temp index gets the settings the next write index
        // gets on rollover: the rollover template's, the data stream's, and the index mode from the index setting providers.
        // Apart from the inherited slice setting, the write index's settings are not reused, because the template may have changed
        // since it was created, and index setting providers derived some of them from the old template (ex. index.routing_path or a
        // source mode), which the new mappings can reject.
        Settings settings = MetadataIndexTemplateService.resolveSettings(mergedTemplate, projectMetadata.componentTemplates())
            .merge(dataStream.getSettings());

        // Only the providers that set the mode run, ex. the logsdb provider for logs-*-* data streams whose template has no mode.
        // The validation index name makes them skip work that only index creation needs, ex. the mapper service of the logsdb provider.
        Settings nextIndexSettings = IndexSettingProviders.collectAdditionalSettings(
            indexSettingProviders.getIndexSettingProviders(),
            MetadataIndexTemplateService.VALIDATE_INDEX_NAME,
            dataStream.getName(),
            projectMetadata.retrieveIndexModeFromTemplate(mergedTemplate),
            mergedTemplate.isRegistryInstalled(),
            projectMetadata,
            Instant.now(),
            settings,
            mappings,
            IndexVersion.current(),
            Set.of(IndexSettings.MODE.getKey())
        ).applyTo(settings);

        Settings.Builder tempIndexSettings = Settings.builder().put(nextIndexSettings);

        // Not using IndexSettings.MODE.get() to avoid validation that may fail at this point.
        String indexModeName = nextIndexSettings.get(IndexSettings.MODE.getKey());
        if (IndexMode.isTsdbName(indexModeName) && IndexMetadata.INDEX_ROUTING_PATH.exists(nextIndexSettings) == false) {
            // The time_series index setting provider computes the routing path or dimensions. Use the same placeholder as the provider.
            tempIndexSettings.putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("path"));
        }

        IndexMetadata tempIndexMetadata = IndexMetadata.builder(nextBackingIndexName)
            .settings(MetadataIndexTemplateService.temporaryIndexSettings(tempIndexSettings.build()))
            .build();

        return indicesService.withTempIndexService(tempIndexMetadata, indexService -> {
            MapperService mapperService = indexService.mapperService();
            if (mapperService == null) {
                return CompressedXContent.fromJSON("{}");
            }
            CompressedXContent mergedMapping = mapperService.merge(
                MapperService.SINGLE_MAPPING_NAME,
                mappings,
                MapperService.MergeReason.INDEX_TEMPLATE
            ).mappingSource();
            /*
             * If the merged mapping contains the old "_doc" type placeholder, we remove it to make things more straightforward for the
             * client:
             */
            Map<String, Object> mergedMappingMap = XContentHelper.convertToMap(mergedMapping.uncompressed(), true, XContentType.JSON).v2();
            if (mergedMappingMap.containsKey(MapperService.SINGLE_MAPPING_NAME)) {
                mergedMapping = ComposableIndexTemplate.convertMappingMapToXContent(
                    (Map<String, ?>) mergedMappingMap.get(MapperService.SINGLE_MAPPING_NAME)
                );
            }
            return mergedMapping;
        });
    }

    private ComposableIndexTemplate getMatchingIndexTemplate(ProjectMetadata projectMetadata) {
        return lookupTemplateForDataStream(name, projectMetadata);
    }

    /**
     * We define that a data stream is considered internal either if it is a system index or if
     * its name starts with a dot.
     *
     * Note: Dot-prefixed internal data streams is a naming convention for internal data streams,
     * but it's not yet enforced.
     * @return true if it's a system index or has a dot-prefixed name.
     */
    public boolean isInternal() {
        return isSystem() || isDotPrefixName(name);
    }

    private static boolean isInternalName(String name, SystemIndices systemIndices) {
        return isDotPrefixName(name) || systemIndices.isSystemDataStream(name);
    }

    private static boolean isDotPrefixName(String name) {
        return name.charAt(0) == '.';
    }

    /**
     * @param timestamp The timestamp used to select a backing index based on its start and end time.
     * @param project   The project that is used to fetch the start and end times for backing indices of this data stream.
     * @return a backing index with a start time that is greater or equal to the provided timestamp and
     *         an end time that is less than the provided timestamp. Otherwise <code>null</code> is returned.
     */
    public Index selectTimeSeriesWriteIndex(Instant timestamp, ProjectMetadata project) {
        for (int i = backingIndices.indices.size() - 1; i >= 0; i--) {
            Index index = backingIndices.indices.get(i);
            IndexMetadata im = project.index(index);

            if (IndexMode.isTsdb(im.getIndexMode()) == false) {
                // Not a tsdb backing index, so skip.
                // (This can happen if this is a migrated tsdb data stream)
                continue;
            }

            Instant start = im.getTimeSeriesStart();
            Instant end = im.getTimeSeriesEnd();
            assert start != null && end != null : "start and end markers cannot be null";
            // Check should be in sync with DataStreamTimestampFieldMapper#validateTimestamp(...) method
            if (timestamp.compareTo(start) >= 0 && timestamp.compareTo(end) < 0) {
                return index;
            }
        }
        return null;
    }

    /**
     * Returns the distinct set of backing indices that cover the given nanosecond epoch timestamps.
     * For each timestamp, {@link #selectTimeSeriesWriteIndex} is called; if a timestamp falls outside
     * all known time ranges the current write index is used as a fallback (matching the single-document
     * behaviour in {@link #getWriteIndex(IndexRequest, ProjectMetadata)}).
     *
     * @param timestampsNanos nanosecond epoch timestamps of the documents in the batch
     * @param project         project metadata used to read backing-index time ranges
     * @return distinct {@link Index} instances, in the order first encountered
     */
    public Set<Index> selectTimeSeriesWriteIndices(long[] timestampsNanos, ProjectMetadata project) {
        if (timestampsNanos.length == 0) {
            return Set.of();
        }
        long min = timestampsNanos[0];
        long max = timestampsNanos[0];
        for (long nanos : timestampsNanos) {
            if (nanos < min) min = nanos;
            if (nanos > max) max = nanos;
        }
        Index minIndexRaw = selectTimeSeriesWriteIndex(Instant.ofEpochMilli(min / 1_000_000L), project);
        Index minIndex = minIndexRaw != null ? minIndexRaw : getWriteIndex();
        if (min == max) {
            return Set.of(minIndex);
        }
        Index maxIndexRaw = selectTimeSeriesWriteIndex(Instant.ofEpochMilli(max / 1_000_000L), project);
        Index maxIndex = maxIndexRaw != null ? maxIndexRaw : getWriteIndex();
        // Backing index time ranges don't overlap, so if min and max resolve to the same index all timestamps do.
        // Only take this shortcut when both raw lookups returned a non-null result: if both min and max are
        // out of every backing-index window, both fall back to the write index and appear equal even though
        // a middle timestamp could land on an older backing index.
        if (minIndexRaw != null && maxIndexRaw != null && minIndex == maxIndex) {
            return Set.of(minIndex);
        }
        Set<Index> result = new LinkedHashSet<>();
        Index last = null;
        for (long nanos : timestampsNanos) {
            Index index = selectTimeSeriesWriteIndex(Instant.ofEpochMilli(nanos / 1_000_000L), project);
            if (index == null) {
                index = getWriteIndex();
            }
            if (index != last) {
                result.add(index);
                last = index;
            }
        }
        return result;
    }

    /**
     * Validates this data stream. If this is a time series data stream then this method validates that temporal range
     * of backing indices (defined by index.time_series.start_time and index.time_series.end_time) do not overlap with each other.
     *
     * @param imSupplier Function that supplies {@link IndexMetadata} instances based on the provided index name
     */
    public void validate(Function<String, IndexMetadata> imSupplier) {
        if (IndexMode.isTsdb(indexMode)) {
            // Get a sorted overview of each backing index with there start and end time range:
            var startAndEndTimes = backingIndices.indices.stream().map(index -> {
                IndexMetadata im = imSupplier.apply(index.getName());
                if (im == null) {
                    throw new IllegalStateException("index [" + index.getName() + "] is not found in the index metadata supplier");
                }
                return im;
            })
                .filter(
                    // Migrated tsdb data streams have non tsdb backing indices:
                    im -> im.getTimeSeriesStart() != null && im.getTimeSeriesEnd() != null
                )
                .map(im -> {
                    Instant start = im.getTimeSeriesStart();
                    Instant end = im.getTimeSeriesEnd();
                    assert end.isAfter(start); // This is also validated by TIME_SERIES_END_TIME setting.
                    return new Tuple<>(im.getIndex().getName(), new Tuple<>(start, end));
                })
                .sorted(Comparator.comparing(entry -> entry.v2().v1())) // Sort by start time
                .toList();

            Tuple<String, Tuple<Instant, Instant>> previous = null;
            var formatter = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER;
            for (var current : startAndEndTimes) {
                if (previous == null) {
                    previous = current;
                } else {
                    // The end_time of previous backing index should be equal or less than start_time of current backing index.
                    // If previous.end_time > current.start_time then we should fail here:
                    if (previous.v2().v2().compareTo(current.v2().v1()) > 0) {
                        String range1 = formatter.format(previous.v2().v1()) + " TO " + formatter.format(previous.v2().v2());
                        String range2 = formatter.format(current.v2().v1()) + " TO " + formatter.format(current.v2().v2());
                        throw new IllegalArgumentException(
                            "backing index ["
                                + previous.v1()
                                + "] with range ["
                                + range1
                                + "] is overlapping with backing index ["
                                + current.v1()
                                + "] with range ["
                                + range2
                                + "]"
                        );
                    }
                }
            }
        }
    }

    @Nullable
    public Map<String, Object> getMetadata() {
        return metadata;
    }

    public Settings getSettings() {
        return settings;
    }

    public CompressedXContent getMappings() {
        return mappings;
    }

    @Override
    public boolean isHidden() {
        return hidden;
    }

    /**
     * Determines whether this data stream is replicated from elsewhere,
     * for example a remote cluster
     *
     * @return Whether this data stream is replicated.
     */
    public boolean isReplicated() {
        return replicated;
    }

    @Override
    public boolean isSystem() {
        return system;
    }

    public boolean isAllowCustomRouting() {
        return allowCustomRouting;
    }

    /**
     * Determines whether this data stream has its failure store enabled explicitly in its metadata.
     */
    public boolean isFailureStoreExplicitlyEnabled() {
        return dataStreamOptions.failureStore() != null && Boolean.TRUE.equals(dataStreamOptions.failureStore().enabled());
    }

    /**
     * Returns whether this data stream has its failure store enabled, either explicitly in its metadata or implicitly via settings.
     *
     * <p>If the failure store is either explicitly enabled or explicitly disabled in its options metadata, that value is returned. If not,
     * it checks whether its name matches one of the patterns in the settings, and that the data stream is not internal (i.e. neither a
     * dot-prefixed nor a system data stream).
     *
     * @param dataStreamFailureStoreSettings The settings to use to determine whether the failure store should be implicitly enabled
     */
    public boolean isFailureStoreEffectivelyEnabled(DataStreamFailureStoreSettings dataStreamFailureStoreSettings) {
        return isFailureStoreEffectivelyEnabled(dataStreamOptions, dataStreamFailureStoreSettings, name, isInternal());
    }

    /**
     * Returns whether a data stream has its failure store enabled, either explicitly in its metadata or implicitly via settings, based
     * on the given parameters. The logic is equivalent to that in
     * {@link #isFailureStoreEffectivelyEnabled(DataStreamFailureStoreSettings)}.
     *
     * @param options The {@link DataStreamOptions} for the data stream (which may be null)
     * @param dataStreamFailureStoreSettings The settings to use to determine whether the failure store should be implicitly enabled
     * @param name The name of the data stream
     * @param systemIndices The {@link SystemIndices} instance to use to determine whether this is a system data stream
     */
    public static boolean isFailureStoreEffectivelyEnabled(
        @Nullable DataStreamOptions options,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        String name,
        SystemIndices systemIndices
    ) {
        return isFailureStoreEffectivelyEnabled(options, dataStreamFailureStoreSettings, name, isInternalName(name, systemIndices));
    }

    private static boolean isFailureStoreEffectivelyEnabled(
        DataStreamOptions options,
        DataStreamFailureStoreSettings dataStreamFailureStoreSettings,
        String name,
        boolean isInternal
    ) {
        if (options != null && options.failureStore() != null && options.failureStore().enabled() != null) {
            return options.failureStore().enabled();
        } else {
            return (isInternal == false) && dataStreamFailureStoreSettings.failureStoreEnabledForDataStreamName(name);
        }
    }

    @Nullable
    public IndexMode getIndexMode() {
        return indexMode;
    }

    /**
     * Retrieves the explicit lifecycle configuration as persisted on the data stream's state.
     * This may differ from the effective lifecycle that can be retrieved by
     * {@link #getEffectiveDataLifecycle(boolean)}
     */
    @Nullable
    public DataStreamLifecycle getDataLifecycle() {
        return lifecycle;
    }

    /**
     * Retrieves the <b>effective</b> lifecycle configuration meant for the backing indices.
     */
    @Nullable
    public DataStreamLifecycle getEffectiveDataLifecycle(boolean minimumLifecycleEnabled) {
        if (isMinimumLifecycleApplicable(minimumLifecycleEnabled)) {
            return DataStreamLifecycle.DEFAULT_DATA_LIFECYCLE;
        }
        return lifecycle;
    }

    /**
     * Returns true if the minimum lifecycle is applicable for this data stream.
     */
    public boolean isMinimumLifecycleApplicable(boolean minimumLifecycleEnabled) {
        return lifecycle == null && minimumLifecycleEnabled && indexMode == IndexMode.TIME_SERIES;
    }

    /**
     * Returns true if the minimum lifecycle is applicable for this index.
     */
    public boolean isMinimumLifecycleApplicable(String index, boolean minimumLifecycleEnabled) {
        return backingIndices.containsIndex(index) && isMinimumLifecycleApplicable(minimumLifecycleEnabled);
    }

    /**
     * Retrieves the effective lifecycle configuration for the failure store. This can be either the configuration provided
     * by a user or the default lifecycle if there are failure indices. NOTE: this does not take into consideration if the
     * failure store is enabled by a cluster setting, please use {@link DataStream#getFailuresLifecycle(Boolean)}.
     */
    @Nullable
    public DataStreamLifecycle getFailuresLifecycle() {
        return getFailuresLifecycle(
            dataStreamOptions != null && dataStreamOptions.failureStore() != null ? dataStreamOptions.failureStore().enabled() : null
        );
    }

    /**
     * Retrieves the effective lifecycle configuration for the failure store. This can be either the configuration provided
     * by a user or the default lifecycle if there are failure indices or if the failure store is enabled by a cluster setting.
     */
    @Nullable
    public DataStreamLifecycle getFailuresLifecycle(Boolean effectivelyEnabledFailureStore) {
        // When there is a lifecycle configured by the user we return it.
        if (dataStreamOptions.failureStore() != null && dataStreamOptions.failureStore().lifecycle() != null) {
            return dataStreamOptions.failureStore().lifecycle();
        }
        // If there are failure indices we always provide the default lifecycle as a default
        return Boolean.TRUE.equals(effectivelyEnabledFailureStore) || getFailureIndices().isEmpty() == false
            ? DataStreamLifecycle.DEFAULT_FAILURE_LIFECYCLE
            : null;
    }

    /**
     * Retrieves the correct lifecycle for the provided index. Returns null if the index does not belong to this data stream
     */
    @Nullable
    public DataStreamLifecycle getDataLifecycleForIndex(Index index) {
        return getEffectiveLifecycleForIndex(index, false);
    }

    /**
     * Retrieves the correct lifecycle for the provided index. Returns null if the index does not belong to this data stream
     */
    @Nullable
    public DataStreamLifecycle getEffectiveLifecycleForIndex(Index index, boolean minimumLifecycleEnabled) {
        if (backingIndices.containsIndex(index.getName())) {
            return getEffectiveDataLifecycle(minimumLifecycleEnabled);
        }
        if (failureIndices.containsIndex(index.getName())) {
            return getFailuresLifecycle();
        }
        return null;
    }

    /**
     * Returns the latest auto sharding event that happened for this data stream
     */
    public DataStreamAutoShardingEvent getAutoShardingEvent() {
        return backingIndices.autoShardingEvent;
    }

    public DataStreamIndices getDataComponent() {
        return backingIndices;
    }

    public DataStreamIndices getFailureComponent() {
        return failureIndices;
    }

    public DataStreamIndices getDataStreamIndices(boolean failureStore) {
        return failureStore ? this.failureIndices : backingIndices;
    }

    /**
     * Performs a rollover on a {@code DataStream} instance and returns a new instance containing
     * the updated list of backing indices and incremented generation.
     *
     * @param writeIndex                new write index
     * @param generation                new generation
     * @param indexModeFromTemplate     the index mode that originates from the template that created this data stream
     * @param autoShardingEvent         the auto sharding event this rollover operation is applying
     * @return new {@code DataStream} instance with the rollover operation applied
     */
    public DataStream rollover(
        Index writeIndex,
        long generation,
        IndexMode indexModeFromTemplate,
        @Nullable DataStreamAutoShardingEvent autoShardingEvent
    ) {
        ensureNotReplicated();
        ensureSafeMigrationToTimeSeries(indexModeFromTemplate);
        return unsafeRollover(writeIndex, generation, indexModeFromTemplate, autoShardingEvent);
    }

    /**
     * Like {@link #rollover(Index, long, IndexMode, DataStreamAutoShardingEvent)}, but does no validation, use with care only.
     */
    public DataStream unsafeRollover(
        Index writeIndex,
        long generation,
        IndexMode indexModeFromTemplate,
        DataStreamAutoShardingEvent autoShardingEvent
    ) {
        IndexMode dsIndexMode = this.indexMode;
        if (dsIndexMode != indexModeFromTemplate) {
            if (IndexMode.isTsdb(indexModeFromTemplate) && (dsIndexMode != null && dsIndexMode != IndexMode.STANDARD)) {
                LOGGER.warn("Changing [{}] index mode from [{}] to [{}]", name, dsIndexMode, indexModeFromTemplate);
            }
            dsIndexMode = indexModeFromTemplate;
        }
        List<Index> backingIndices = new ArrayList<>(this.backingIndices.indices);
        backingIndices.add(writeIndex);
        return copy().setBackingIndices(
            this.backingIndices.copy().setIndices(backingIndices).setAutoShardingEvent(autoShardingEvent).setRolloverOnWrite(false).build()
        ).setGeneration(generation).setIndexMode(dsIndexMode).build();
    }

    /**
     * Performs a rollover on the failure store of a {@code DataStream} instance and returns a new instance containing
     * the updated list of failure store indices and incremented generation.
     *
     * @param writeIndex new failure store write index
     * @param generation new generation
     * @return new {@code DataStream} instance with the rollover operation applied
     */
    public DataStream rolloverFailureStore(Index writeIndex, long generation) {
        ensureNotReplicated();

        return unsafeRolloverFailureStore(writeIndex, generation);
    }

    /**
     * Like {@link #rolloverFailureStore(Index, long)}, but does no validation, use with care only.
     */
    public DataStream unsafeRolloverFailureStore(Index writeIndex, long generation) {
        List<Index> failureIndices = new ArrayList<>(this.failureIndices.indices);
        failureIndices.add(writeIndex);
        return copy().setGeneration(generation).setFailureIndices(this.failureIndices.copy().setIndices(failureIndices).build()).build();
    }

    /**
     * Generates the next write index name and <code>generation</code> to be used for rolling over this data stream.
     *
     * @param project Project metadata
     * @param dataStreamIndices The data stream indices that we're generating the next write index name and generation for
     * @return tuple of the next write index name and next generation.
     */
    public Tuple<String, Long> nextWriteIndexAndGeneration(ProjectMetadata project, DataStreamIndices dataStreamIndices) {
        ensureNotReplicated();
        return unsafeNextWriteIndexAndGeneration(project, dataStreamIndices);
    }

    /**
     * Like {@link #nextWriteIndexAndGeneration(ProjectMetadata, DataStreamIndices)}, but does no validation, use with care only.
     */
    public Tuple<String, Long> unsafeNextWriteIndexAndGeneration(ProjectMetadata project, DataStreamIndices dataStreamIndices) {
        String newWriteIndexName;
        long generation = this.generation;
        long currentTimeMillis = timeProvider.getAsLong();
        do {
            newWriteIndexName = dataStreamIndices.generateName(name, ++generation, currentTimeMillis);
        } while (project.hasIndexAbstraction(newWriteIndexName));
        return Tuple.tuple(newWriteIndexName, generation);
    }

    private void ensureNotReplicated() {
        if (replicated) {
            throw new IllegalArgumentException("data stream [" + name + "] cannot be rolled over, because it is a replicated data stream");
        }
    }

    private void ensureSafeMigrationToTimeSeries(IndexMode indexModeFromTemplate) {
        IndexMode dsIndexMode = this.indexMode == null ? IndexMode.STANDARD : this.indexMode;
        if (IndexMode.isTsdb(indexModeFromTemplate) && IndexMode.isTsdb(dsIndexMode) == false && dsIndexMode != IndexMode.STANDARD) {
            throw new IllegalArgumentException(
                "data stream ["
                    + name
                    + "] cannot be rolled over, because migrating from ["
                    + dsIndexMode.getName()
                    + "] to ["
                    + indexModeFromTemplate.getName()
                    + "] is not supported, please first change the [index.mode] in the template to ["
                    + IndexMode.STANDARD.getName()
                    + "], roll over, and try again."
            );
        }
    }

    /**
     * Removes the specified backing index and returns a new {@code DataStream} instance with
     * the remaining backing indices.
     *
     * @param index the backing index to remove
     * @return new {@code DataStream} instance with the remaining backing indices
     * @throws IllegalArgumentException if {@code index} is not a backing index or is the current write index of the data stream
     */
    public DataStream removeBackingIndex(Index index) {
        int backingIndexPosition = backingIndices.indices.indexOf(index);

        if (backingIndexPosition == -1) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "index [%s] is not part of data stream [%s]", index.getName(), name)
            );
        }
        if (backingIndices.indices.size() == (backingIndexPosition + 1)) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot remove backing index [%s] of data stream [%s] because it is the write index",
                    index.getName(),
                    name
                )
            );
        }

        List<Index> backingIndices = new ArrayList<>(this.backingIndices.indices);
        backingIndices.remove(index);
        assert backingIndices.size() == this.backingIndices.indices.size() - 1;
        return copy().setBackingIndices(this.backingIndices.copy().setIndices(backingIndices).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Removes the specified failure store index and returns a new {@code DataStream} instance with
     * the remaining failure store indices.
     *
     * @param index the failure store index to remove
     * @return new {@code DataStream} instance with the remaining failure store indices
     * @throws IllegalArgumentException if {@code index} is not a failure store index or is the current failure store write index of the
     * data stream
     */
    public DataStream removeFailureStoreIndex(Index index) {
        int failureIndexPosition = failureIndices.indices.indexOf(index);

        if (failureIndexPosition == -1) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "index [%s] is not part of data stream [%s] failure store", index.getName(), name)
            );
        }

        // If this is the write index, we're marking the failure store for lazy rollover, to make sure a new write index gets created on the
        // next write. We do this regardless of whether it's the last index in the failure store or not.
        boolean rolloverOnWrite = failureIndices.indices.size() == (failureIndexPosition + 1);
        List<Index> updatedFailureIndices = new ArrayList<>(failureIndices.indices);
        updatedFailureIndices.remove(index);
        assert updatedFailureIndices.size() == failureIndices.indices.size() - 1;
        return copy().setFailureIndices(failureIndices.copy().setIndices(updatedFailureIndices).setRolloverOnWrite(rolloverOnWrite).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Replaces the specified backing index with a new index and returns a new {@code DataStream} instance with
     * the modified backing indices. An {@code IllegalArgumentException} is thrown if the index to be replaced
     * is not a backing index for this data stream or if it is the {@code DataStream}'s write index.
     *
     * @param existingBackingIndex the backing index to be replaced
     * @param newBackingIndex      the new index that will be part of the {@code DataStream}
     * @return new {@code DataStream} instance with backing indices that contain replacement index instead of the specified
     * existing index.
     */
    public DataStream replaceBackingIndex(Index existingBackingIndex, Index newBackingIndex) {
        List<Index> backingIndices = new ArrayList<>(this.backingIndices.indices);
        int backingIndexPosition = backingIndices.indexOf(existingBackingIndex);
        if (backingIndexPosition == -1) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "index [%s] is not part of data stream [%s]", existingBackingIndex.getName(), name)
            );
        }
        if (this.backingIndices.indices.size() == (backingIndexPosition + 1)) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot replace backing index [%s] of data stream [%s] because it is the write index",
                    existingBackingIndex.getName(),
                    name
                )
            );
        }
        backingIndices.set(backingIndexPosition, newBackingIndex);
        return copy().setBackingIndices(this.backingIndices.copy().setIndices(backingIndices).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Replaces the specified failure store index with a new index and returns a new {@code DataStream} instance with
     * the modified backing indices. An {@code IllegalArgumentException} is thrown if the index to be replaced
     * is not a failure store index for this data stream or if it is the {@code DataStream}'s failure store write index.
     *
     * @param existingFailureIndex the failure store index to be replaced
     * @param newFailureIndex      the new index that will be part of the {@code DataStream}
     * @return new {@code DataStream} instance with failure store indices that contain replacement index instead of the specified
     * existing index.
     */
    public DataStream replaceFailureStoreIndex(Index existingFailureIndex, Index newFailureIndex) {
        List<Index> currentFailureIndices = new ArrayList<>(failureIndices.indices);
        int failureIndexPosition = currentFailureIndices.indexOf(existingFailureIndex);
        if (failureIndexPosition == -1) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "index [%s] is not part of data stream [%s] failure store", existingFailureIndex.getName(), name)
            );
        }
        if (failureIndices.indices.size() == (failureIndexPosition + 1)) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot replace failure index [%s] of data stream [%s] because it is the failure store write index",
                    existingFailureIndex.getName(),
                    name
                )
            );
        }
        currentFailureIndices.set(failureIndexPosition, newFailureIndex);
        return copy().setFailureIndices(this.failureIndices.copy().setIndices(currentFailureIndices).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Adds the specified index as a backing index and returns a new {@code DataStream} instance with the new combination
     * of backing indices.
     *
     * @param index index to add to the data stream
     * @return new {@code DataStream} instance with the added backing index
     * @throws IllegalArgumentException if {@code index} is ineligible to be a backing index for the data stream
     */
    public DataStream addBackingIndex(ProjectMetadata project, Index index) {
        // validate that index is not part of another data stream
        final var parentDataStream = project.getIndicesLookup().get(index.getName()).getParentDataStream();
        if (parentDataStream != null) {
            validateDataStreamAlreadyContainsIndex(index, parentDataStream, false);
            return this;
        }

        // ensure that no aliases reference index
        ensureNoAliasesOnIndex(project, index);

        return unsafeAddBackingIndex(index);
    }

    /**
     * Adds the specified index as a backing index and returns a new {@code DataStream} instance with the new combination
     * of backing indices. This should be used only for just created indices because it does not check if the backing
     * index belongs to another data stream. For any other case, use {@link #addBackingIndex(ProjectMetadata, Index)} instead.
     *
     * @param index index to add to the data stream
     * @return new {@code DataStream} instance with the added backing index
     */
    public DataStream unsafeAddBackingIndex(Index index) {
        // We do not use the contain method of DataStreamIndices because it will create a set,
        // but we only need to check a single index and then we create a new DataStream.
        if (backingIndices.indices.contains(index)) {
            return this;
        }

        List<Index> backingIndices = new ArrayList<>(this.backingIndices.indices.size() + 1);
        backingIndices.add(index);
        backingIndices.addAll(this.backingIndices.indices);
        assert backingIndices.size() == this.backingIndices.indices.size() + 1;
        return copy().setBackingIndices(this.backingIndices.copy().setIndices(backingIndices).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Adds the specified index as a failure store index and returns a new {@code DataStream} instance with the new combination
     * of failure store indices.
     *
     * @param index index to add to the data stream's failure store
     * @return new {@code DataStream} instance with the added failure store index
     * @throws IllegalArgumentException if {@code index} is ineligible to be a failure store index for the data stream
     */
    public DataStream addFailureStoreIndex(ProjectMetadata project, Index index) {
        // validate that index is not part of another data stream
        final var parentDataStream = project.getIndicesLookup().get(index.getName()).getParentDataStream();
        if (parentDataStream != null) {
            validateDataStreamAlreadyContainsIndex(index, parentDataStream, true);
            return this;
        }

        ensureNoAliasesOnIndex(project, index);

        List<Index> updatedFailureIndices = new ArrayList<>(failureIndices.indices.size() + 1);
        updatedFailureIndices.add(index);
        updatedFailureIndices.addAll(failureIndices.indices);
        assert updatedFailureIndices.size() == failureIndices.indices.size() + 1;
        return copy().setFailureIndices(failureIndices.copy().setIndices(updatedFailureIndices).build())
            .setGeneration(generation + 1)
            .build();
    }

    /**
     * Given an index and its parent data stream, determine if the parent data stream is the same as this one, and if it is, check if the
     * index is already in the correct indices list.
     *
     * @param index The index to check for
     * @param parentDataStream The data stream the index already belongs to
     * @param targetFailureStore true if the index should be added to the failure store, false if it should be added to the backing indices
     * @throws IllegalArgumentException if the index belongs to a different data stream, or if it is in the wrong index set
     */
    private void validateDataStreamAlreadyContainsIndex(Index index, DataStream parentDataStream, boolean targetFailureStore) {
        if (parentDataStream.equals(this) == false || (parentDataStream.isFailureStoreIndex(index.getName()) != targetFailureStore)) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot add index [%s] to data stream [%s] because it is already a %s index on data stream [%s]",
                    index.getName(),
                    getName(),
                    parentDataStream.isFailureStoreIndex(index.getName()) ? "failure store" : "backing",
                    parentDataStream.getName()
                )
            );
        }
    }

    private void ensureNoAliasesOnIndex(ProjectMetadata project, Index index) {
        IndexMetadata im = project.index(project.getIndicesLookup().get(index.getName()).getWriteIndex());
        if (im.getAliases().size() > 0) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "cannot add index [%s] to data stream [%s] until its %s [%s] %s removed",
                    index.getName(),
                    getName(),
                    im.getAliases().size() > 1 ? "aliases" : "alias",
                    Strings.collectionToCommaDelimitedString(im.getAliases().keySet().stream().sorted().toList()),
                    im.getAliases().size() > 1 ? "are" : "is"
                )
            );
        }
    }

    public DataStream promoteDataStream() {
        return copy().setReplicated(false).build();
    }

    /**
     * Reconciles this data stream with a list of indices available in a snapshot. Allows snapshots to store accurate data
     * stream definitions that do not reference backing indices and failure indices not contained in the snapshot.
     *
     * @param indicesInSnapshot List of indices in the snapshot
     * @param snapshotMetadataBuilder a metadata builder with the current view of the snapshot metadata
     * @return Reconciled {@link DataStream} instance or {@code null} if no reconciled version of this data stream could be built from the
     *         given indices
     */
    @Nullable
    @Deprecated
    public DataStream snapshot(Set<String> indicesInSnapshot, Metadata.Builder snapshotMetadataBuilder) {
        @FixForMultiProject
        final ProjectId projectId = ProjectId.DEFAULT;
        ProjectMetadata.Builder project = snapshotMetadataBuilder.getProject(projectId);
        if (project == null) {
            project = ProjectMetadata.builder(projectId);
            snapshotMetadataBuilder.put(project);
        }
        return snapshot(indicesInSnapshot, project);
    }

    /**
     * Reconciles this data stream with a list of indices available in a snapshot. Allows snapshots to store accurate data
     * stream definitions that do not reference backing indices and failure indices not contained in the snapshot.
     *
     * @param indicesInSnapshot List of indices in the snapshot
     * @param snapshotMetadataBuilder a project metadata builder with the current view of the snapshot metadata
     * @return Reconciled {@link DataStream} instance or {@code null} if no reconciled version of this data stream could be built from the
     *         given indices
     */
    public DataStream snapshot(Set<String> indicesInSnapshot, ProjectMetadata.Builder snapshotMetadataBuilder) {
        boolean backingIndicesChanged = false;
        boolean failureIndicesChanged = false;

        // do not include indices not available in the snapshot
        List<Index> reconciledBackingIndices = this.backingIndices.indices;
        if (isAnyIndexMissing(this.backingIndices.getIndices(), snapshotMetadataBuilder, indicesInSnapshot)) {
            reconciledBackingIndices = new ArrayList<>(this.backingIndices.indices);
            backingIndicesChanged = reconciledBackingIndices.removeIf(x -> indicesInSnapshot.contains(x.getName()) == false);
            if (reconciledBackingIndices.isEmpty()) {
                return null;
            }
        }

        List<Index> reconciledFailureIndices = this.failureIndices.indices;
        if (isAnyIndexMissing(failureIndices.indices, snapshotMetadataBuilder, indicesInSnapshot)) {
            reconciledFailureIndices = new ArrayList<>(this.failureIndices.indices);
            failureIndicesChanged = reconciledFailureIndices.removeIf(x -> indicesInSnapshot.contains(x.getName()) == false);
        }

        if (backingIndicesChanged == false && failureIndicesChanged == false) {
            return this;
        }

        Builder builder = copy();
        if (backingIndicesChanged) {
            builder.setBackingIndices(backingIndices.copy().setIndices(reconciledBackingIndices).build());
        }
        if (failureIndicesChanged) {
            builder.setFailureIndices(failureIndices.copy().setIndices(reconciledFailureIndices).build());
        }
        return builder.setMetadata(metadata == null ? null : new HashMap<>(metadata)).build();
    }

    private static boolean isAnyIndexMissing(List<Index> indices, ProjectMetadata.Builder builder, Set<String> indicesInSnapshot) {
        for (Index index : indices) {
            final String indexName = index.getName();
            if (builder.get(indexName) == null || indicesInSnapshot.contains(indexName) == false) {
                return true;
            }
        }
        return false;
    }

    /**
     * Iterate over either the backing indices, failure indices or both depending on the types param
     * and return the ones that are managed by the data stream lifecycle and older than the supplied
     * {@link TimeValue}.
     * NOTE that this specifically does not return the write index of the data stream as usually retention
     * is treated differently for the write index (i.e. they first need to be rolled over)
     */
    public Set<Index> getIndicesOlderThan(
        Function<String, IndexMetadata> indexMetadataSupplier,
        LongSupplier nowSupplier,
        TimeValue effectiveRetention,
        DatastreamIndexTypes types
    ) {
        if (effectiveRetention == null) {
            return Set.of();
        }

        Set<Index> indices = new HashSet<>();
        if (types == DatastreamIndexTypes.ALL || types == DatastreamIndexTypes.BACKING_INDICES) {
            indices.addAll(getDataStreamIndices(false).getIndices());
        }
        if (types == DatastreamIndexTypes.ALL || types == DatastreamIndexTypes.FAILURE_INDICES) {
            indices.addAll(getDataStreamIndices(true).getIndices());
        }

        return getNonWriteIndicesOlderThan(
            indices,
            effectiveRetention,
            indexMetadataSupplier,
            indexMetadata -> isIndexManagedByDataStreamLifecycle(indexMetadata, false),
            nowSupplier
        );
    }

    /**
     * Returns a list of downsampling rounds this index is eligible for (based on the rounds `after` configuration) or
     * an empty list if this data streams' lifecycle doesn't have downsampling configured or the index's generation age
     * doesn't yet match any `after` downsampling configuration.
     *
     * An empty list is returned for indices that are not time series.
     */
    public List<DownsamplingRound> getDownsamplingRoundsFor(
        Index index,
        Function<String, IndexMetadata> indexMetadataSupplier,
        LongSupplier nowSupplier
    ) {
        assert backingIndices.indices.contains(index) : "the provided index must be a backing index for this datastream";
        if (lifecycle == null || lifecycle.downsamplingRounds() == null) {
            return List.of();
        }

        IndexMetadata indexMetadata = indexMetadataSupplier.apply(index.getName());
        if (indexMetadata == null || IndexSettings.MODE.get(indexMetadata.getSettings()).isTsdb() == false) {
            return List.of();
        }
        TimeValue indexGenerationTime = getGenerationLifecycleDate(indexMetadata);

        if (indexGenerationTime != null) {
            long nowMillis = nowSupplier.getAsLong();
            long indexGenerationTimeMillis = indexGenerationTime.millis();
            List<DownsamplingRound> orderedRoundsForIndex = new ArrayList<>(lifecycle.downsamplingRounds().size());
            for (DownsamplingRound round : lifecycle.downsamplingRounds()) {
                if (nowMillis >= indexGenerationTimeMillis + round.after().getMillis()) {
                    orderedRoundsForIndex.add(round);
                }
            }
            return orderedRoundsForIndex;
        }
        return List.of();
    }

    /**
     * Filters the given <code>indices</code> that are older than the provided age and populates <code>olderIndices</code>,
     * excluding the write indices. The index age is calculated from the rollover or index creation date (or
     * the origination date if present). If an indices predicate is provided the returned list of indices will
     * be filtered according to the predicate definition. This is useful for things like "return only
     * the indices that are managed by the data stream lifecycle".
     */
    private Set<Index> getNonWriteIndicesOlderThan(
        Set<Index> indices,
        TimeValue retentionPeriod,
        Function<String, IndexMetadata> indexMetadataSupplier,
        @Nullable Predicate<IndexMetadata> indicesPredicate,
        LongSupplier nowSupplier
    ) {
        if (indices.isEmpty()) {
            return Set.of();
        }
        Set<Index> olderIndices = new HashSet<>();
        for (Index index : indices) {
            if (isIndexOlderThan(index, retentionPeriod.getMillis(), nowSupplier.getAsLong(), indicesPredicate, indexMetadataSupplier)) {
                olderIndices.add(index);
            }
        }
        return Set.copyOf(olderIndices);
    }

    private boolean isIndexOlderThan(
        Index index,
        long retentionPeriod,
        long now,
        Predicate<IndexMetadata> indicesPredicate,
        Function<String, IndexMetadata> indexMetadataSupplier
    ) {
        IndexMetadata indexMetadata = indexMetadataSupplier.apply(index.getName());
        if (indexMetadata == null) {
            // we would normally throw exception in a situation like this however, this is meant to be a helper method
            // so let's ignore deleted indices
            return false;
        }
        TimeValue indexLifecycleDate = getGenerationLifecycleDate(indexMetadata);
        return indexLifecycleDate != null
            && now >= indexLifecycleDate.getMillis() + retentionPeriod
            && (indicesPredicate == null || indicesPredicate.test(indexMetadata));
    }

    /**
     * Checks if the provided backing index is effectively managed by the data stream lifecycle as part of this data stream.
     * If the index is not a backing index or a failure store index of this data stream, or we cannot supply its metadata
     * we return false.
     */
    public boolean isIndexManagedByDataStreamLifecycle(
        Index index,
        Function<String, IndexMetadata> indexMetadataSupplier,
        boolean minimumLifecycleEnabled
    ) {
        if (containsIndex(index.getName()) == false) {
            return false;
        }
        IndexMetadata indexMetadata = indexMetadataSupplier.apply(index.getName());
        if (indexMetadata == null) {
            // the index was deleted
            return false;
        }
        return isIndexManagedByDataStreamLifecycle(indexMetadata, minimumLifecycleEnabled);
    }

    /**
     * Checks if the provided backing index is effectively managed by the data stream lifecycle as part of this data stream.
     * If the index is not a backing index or a failure store index of this data stream we return false.
     */
    private boolean isIndexManagedByDataStreamLifecycle(IndexMetadata indexMetadata, boolean minimumLifecycleEnabled) {
        Settings settings = indexMetadata.getSettings();
        IndexMode indexMode = indexMetadata.getIndexMode();
        var lifecycle = getEffectiveLifecycleForIndex(indexMetadata.getIndex(), minimumLifecycleEnabled);
        return lifecycleManagedBy(indexMetadata.getLifecyclePolicyName(), lifecycle, settings, indexMode) == LifecycleManagedBy.DLM;
    }

    /**
     * Resolves which lifecycle feature is managing the resources given the provided arguments.
     * @param ilmPolicy the ILM policy name that is configured or null
     * @param dataStreamLifecycle the lifecycle configuration or null
     * @param preferIlmSupplier a supplier of the prefer_ilm value
     * @param indexMode the index mode of the resource, because LOOKUP resources are unmanaged by definition
     * @return the enum denoting which feature is managing this resource.
     */
    public static LifecycleManagedBy lifecycleManagedBy(
        String ilmPolicy,
        DataStreamLifecycle dataStreamLifecycle,
        BooleanSupplier preferIlmSupplier,
        IndexMode indexMode
    ) {
        if (indexMode == IndexMode.LOOKUP) {
            return LifecycleManagedBy.UNMANAGED;
        }
        assert ilmPolicy == null || Strings.hasText(ilmPolicy);
        boolean lifecycleEnabled = dataStreamLifecycle != null && dataStreamLifecycle.enabled();
        if (ilmPolicy != null && lifecycleEnabled) {
            // when both ILM and data stream lifecycle are configured, choose depending on the configured preference for this backing index
            return preferIlmSupplier.getAsBoolean() ? LifecycleManagedBy.ILM : LifecycleManagedBy.DLM;
        }
        if (lifecycleEnabled) {
            return LifecycleManagedBy.DLM;
        }
        if (ilmPolicy != null) {
            return LifecycleManagedBy.ILM;
        }
        return LifecycleManagedBy.UNMANAGED;
    }

    /**
     * Resolves which lifecycle feature is managing the resources given the provided arguments.
     * @param ilmPolicy the ILM policy name that is configured or null
     * @param dataStreamLifecycle the lifecycle configuration or null
     * @param settings the settings in case we need to retrieve the prefer_ilm value
     * @param indexMode the index mode of the resource, because LOOKUP resources are unmanaged by definition
     * @return the enum denoting which feature is managing this resource.
     */
    public static LifecycleManagedBy lifecycleManagedBy(
        String ilmPolicy,
        DataStreamLifecycle dataStreamLifecycle,
        Settings settings,
        IndexMode indexMode
    ) {
        return lifecycleManagedBy(ilmPolicy, dataStreamLifecycle, () -> PREFER_ILM_SETTING.get(settings), indexMode);
    }

    /**
     * Returns the generation date of the index whose metadata is passed. The generation date of the index represents the time at which the
     * index started progressing towards the user configurable / business specific parts of the lifecycle (e.g. retention).
     * The generation date is the origination date if it exists, or the rollover date if it exists and the origination date does not, or
     * the creation date if neither the origination date nor the rollover date exist.
     * If the index is the write index the generation date will be null because it is not eligible for retention or other parts of the
     * lifecycle.
     * @param indexMetadata The metadata of the index whose generation date is returned
     * @return The generation date of the index, or null if this is the write index
     */
    @Nullable
    public TimeValue getGenerationLifecycleDate(IndexMetadata indexMetadata) {
        if (indexMetadata.getIndex().equals(getWriteIndex()) || indexMetadata.getIndex().equals(getWriteFailureIndex())) {
            return null;
        }
        Long originationDate = indexMetadata.getSettings().getAsLong(LIFECYCLE_ORIGINATION_DATE, null);
        RolloverInfo rolloverInfo = indexMetadata.getRolloverInfos().get(getName());
        if (rolloverInfo != null) {
            return TimeValue.timeValueMillis(Objects.requireNonNullElseGet(originationDate, rolloverInfo::getTime));
        } else {
            return TimeValue.timeValueMillis(Objects.requireNonNullElseGet(originationDate, indexMetadata::getCreationDate));
        }
    }

    /**
     * Generates the name of the index that conforms to the default naming convention for backing indices
     * on data streams given the specified data stream name and generation and the current system time.
     *
     * @param dataStreamName name of the data stream
     * @param generation generation of the data stream
     * @return backing index name
     */
    public static String getDefaultBackingIndexName(String dataStreamName, long generation) {
        return getDefaultBackingIndexName(dataStreamName, generation, System.currentTimeMillis());
    }

    /**
     * Generates the name of the index that conforms to the default naming convention for backing indices
     * on data streams given the specified data stream name, generation, and time.
     *
     * @param dataStreamName name of the data stream
     * @param generation generation of the data stream
     * @param epochMillis creation time for the backing index
     * @return backing index name
     */
    public static String getDefaultBackingIndexName(String dataStreamName, long generation, long epochMillis) {
        return getDefaultIndexName(BACKING_INDEX_PREFIX, dataStreamName, generation, epochMillis);
    }

    /**
     * Generates the name of the index that conforms to the default naming convention for backing indices
     * on data streams given the specified data stream name, generation, and time.
     *
     * @param dataStreamName name of the data stream
     * @param generation generation of the data stream
     * @param epochMillis creation time for the backing index
     * @return backing index name
     */
    public static String getDefaultFailureStoreName(String dataStreamName, long generation, long epochMillis) {
        return getDefaultIndexName(FAILURE_STORE_PREFIX, dataStreamName, generation, epochMillis);
    }

    /**
     * Generates the name of the index that conforms to the default naming convention for indices
     * on data streams given the specified prefix, data stream name, generation, and time.
     *
     * @param prefix the prefix that the index name should have
     * @param dataStreamName name of the data stream
     * @param generation generation of the data stream
     * @param epochMillis creation time for the backing index
     * @return backing index name
     */
    private static String getDefaultIndexName(String prefix, String dataStreamName, long generation, long epochMillis) {
        return String.format(Locale.ROOT, prefix + "%s-%s-%06d", dataStreamName, DATE_FORMATTER.formatMillis(epochMillis), generation);
    }

    static String readName(StreamInput in) throws IOException {
        String name = in.readString();
        in.readString(); // TODO: clear out the timestamp field, which is a constant https://github.com/elastic/elasticsearch/issues/101991
        return name;
    }

    static List<Index> readIndices(StreamInput in) throws IOException {
        return in.readCollectionAsImmutableList(Index::new);
    }

    public static Diff<DataStream> readDiffFrom(StreamInput in) throws IOException {
        return SimpleDiffable.readDiffFrom(DataStream::read, in);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(name);
        out.writeString(TIMESTAMP_FIELD_NAME); // TODO: clear this out in the future https://github.com/elastic/elasticsearch/issues/101991
        out.writeCollection(backingIndices.indices);
        out.writeVLong(generation);
        out.writeGenericMap(metadata);
        out.writeBoolean(hidden);
        out.writeBoolean(replicated);
        out.writeBoolean(system);
        out.writeBoolean(allowCustomRouting);
        out.writeOptionalEnum(indexMode);
        out.writeOptionalWriteable(lifecycle);
        out.writeCollection(failureIndices.indices);
        out.writeBoolean(backingIndices.rolloverOnWrite);
        out.writeOptionalWriteable(backingIndices.autoShardingEvent);
        out.writeBoolean(failureIndices.rolloverOnWrite);
        out.writeOptionalWriteable(failureIndices.autoShardingEvent);
        out.writeOptionalWriteable(dataStreamOptions.isEmpty() ? null : dataStreamOptions);
        if (out.getTransportVersion().supports(SETTINGS_IN_DATA_STREAMS)) {
            settings.writeTo(out);
        }
        if (out.getTransportVersion().supports(MAPPINGS_IN_DATA_STREAMS)) {
            mappings.writeTo(out);
        }
    }

    public static final ParseField NAME_FIELD = new ParseField("name");
    public static final ParseField TIMESTAMP_FIELD_FIELD = new ParseField("timestamp_field");
    public static final ParseField INDICES_FIELD = new ParseField("indices");
    public static final ParseField GENERATION_FIELD = new ParseField("generation");
    public static final ParseField METADATA_FIELD = new ParseField("_meta");
    public static final ParseField HIDDEN_FIELD = new ParseField("hidden");
    public static final ParseField REPLICATED_FIELD = new ParseField("replicated");
    public static final ParseField SYSTEM_FIELD = new ParseField("system");
    public static final ParseField ALLOW_CUSTOM_ROUTING = new ParseField("allow_custom_routing");
    public static final ParseField INDEX_MODE = new ParseField("index_mode");
    public static final ParseField LIFECYCLE = new ParseField("lifecycle");
    // TODO: clear out the failure_store field, which is redundant https://github.com/elastic/elasticsearch/issues/127071
    public static final ParseField FAILURE_STORE_FIELD = new ParseField("failure_store");
    public static final ParseField FAILURE_INDICES_FIELD = new ParseField("failure_indices");
    public static final ParseField ROLLOVER_ON_WRITE_FIELD = new ParseField("rollover_on_write");
    public static final ParseField AUTO_SHARDING_FIELD = new ParseField("auto_sharding");
    public static final ParseField FAILURE_ROLLOVER_ON_WRITE_FIELD = new ParseField("failure_rollover_on_write");
    public static final ParseField FAILURE_AUTO_SHARDING_FIELD = new ParseField("failure_auto_sharding");
    public static final ParseField DATA_STREAM_OPTIONS_FIELD = new ParseField("options");
    public static final ParseField SETTINGS_FIELD = new ParseField("settings");
    public static final ParseField MAPPINGS_FIELD = new ParseField("mappings");

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<DataStream, Void> PARSER = new ConstructingObjectParser<>(
        "data_stream",
        args -> new DataStream(
            (String) args[0],
            (Long) args[2],
            (Map<String, Object>) args[3],
            args[17] == null ? Settings.EMPTY : (Settings) args[17],
            args[18] == null ? EMPTY_MAPPINGS : (CompressedXContent) args[18],
            args[4] != null && (boolean) args[4],
            args[5] != null && (boolean) args[5],
            args[6] != null && (boolean) args[6],
            System::currentTimeMillis,
            args[7] != null && (boolean) args[7],
            args[8] != null ? IndexMode.fromString((String) args[8]) : null,
            (DataStreamLifecycle) args[9],
            args[16] != null ? (DataStreamOptions) args[16] : DataStreamOptions.EMPTY,
            new DataStreamIndices(
                BACKING_INDEX_PREFIX,
                (List<Index>) args[1],
                args[10] != null && (boolean) args[10],
                (DataStreamAutoShardingEvent) args[11]
            ),
            new DataStreamIndices(
                FAILURE_STORE_PREFIX,
                args[13] != null ? (List<Index>) args[13] : List.of(),
                // If replicated (args[5]) is null or exists and is false, and the failure index list (args[13]) is null or
                // exists and is empty, then force the rollover on write field to true. If none of those conditions are met,
                // then use the rollover on write value (args[14]) present in the parser.
                ((args[5] == null || ((boolean) args[5] == false)) && (args[13] == null || ((List<Index>) args[13]).isEmpty()))
                    || (args[14] != null && (boolean) args[14]),
                (DataStreamAutoShardingEvent) args[15]
            )
        )
    );

    static {
        PARSER.declareString(ConstructingObjectParser.constructorArg(), NAME_FIELD);
        final ConstructingObjectParser<String, Void> tsFieldParser = new ConstructingObjectParser<>("timestamp_field", args -> {
            if (TIMESTAMP_FIELD_NAME.equals(args[0]) == false) {
                throw new IllegalArgumentException("unexpected timestamp field [" + args[0] + "]");
            }
            return TIMESTAMP_FIELD_NAME;
        });
        tsFieldParser.declareString(ConstructingObjectParser.constructorArg(), NAME_FIELD);
        PARSER.declareObject((f, v) -> { assert v == TIMESTAMP_FIELD_NAME; }, tsFieldParser, TIMESTAMP_FIELD_FIELD);
        PARSER.declareObjectArray(ConstructingObjectParser.constructorArg(), (p, c) -> Index.fromXContent(p), INDICES_FIELD);
        PARSER.declareLong(ConstructingObjectParser.constructorArg(), GENERATION_FIELD);
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> p.map(), METADATA_FIELD);
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), HIDDEN_FIELD);
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), REPLICATED_FIELD);
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), SYSTEM_FIELD);
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), ALLOW_CUSTOM_ROUTING);
        PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), INDEX_MODE);
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> DataStreamLifecycle.dataLifecycleFromXContent(p),
            LIFECYCLE
        );
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), ROLLOVER_ON_WRITE_FIELD);
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> DataStreamAutoShardingEvent.fromXContent(p),
            AUTO_SHARDING_FIELD
        );
        // TODO: clear out the failure_store field, which is redundant https://github.com/elastic/elasticsearch/issues/127071
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), FAILURE_STORE_FIELD);
        PARSER.declareObjectArray(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> Index.fromXContent(p),
            FAILURE_INDICES_FIELD
        );
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), FAILURE_ROLLOVER_ON_WRITE_FIELD);
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> DataStreamAutoShardingEvent.fromXContent(p),
            FAILURE_AUTO_SHARDING_FIELD
        );
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> DataStreamOptions.fromXContent(p),
            DATA_STREAM_OPTIONS_FIELD
        );
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> Settings.fromXContent(p), SETTINGS_FIELD);
        PARSER.declareField(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> { return Template.parseMappings(p); },
            MAPPINGS_FIELD,
            ObjectParser.ValueType.VALUE_OBJECT_ARRAY
        );
    }

    public static DataStream fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return toXContent(builder, params, null, null);
    }

    /**
     * Converts the data stream to XContent and passes the RolloverConditions, when provided, to the lifecycle.
     */
    public XContentBuilder toXContent(
        XContentBuilder builder,
        Params params,
        @Nullable RolloverConfiguration rolloverConfiguration,
        @Nullable DataStreamGlobalRetention globalRetention
    ) throws IOException {
        builder.startObject();
        builder.field(NAME_FIELD.getPreferredName(), name);
        builder.field(TIMESTAMP_FIELD_FIELD.getPreferredName())
            .startObject()
            .field(NAME_FIELD.getPreferredName(), TIMESTAMP_FIELD_NAME)
            .endObject();
        builder.xContentList(INDICES_FIELD.getPreferredName(), backingIndices.indices);
        builder.field(GENERATION_FIELD.getPreferredName(), generation);
        if (metadata != null) {
            builder.field(METADATA_FIELD.getPreferredName(), metadata);
        }
        builder.field(HIDDEN_FIELD.getPreferredName(), hidden);
        builder.field(REPLICATED_FIELD.getPreferredName(), replicated);
        builder.field(SYSTEM_FIELD.getPreferredName(), system);
        builder.field(ALLOW_CUSTOM_ROUTING.getPreferredName(), allowCustomRouting);
        if (failureIndices.indices.isEmpty() == false) {
            builder.xContentList(FAILURE_INDICES_FIELD.getPreferredName(), failureIndices.indices);
        }
        builder.field(FAILURE_ROLLOVER_ON_WRITE_FIELD.getPreferredName(), failureIndices.rolloverOnWrite);
        if (failureIndices.autoShardingEvent != null) {
            builder.startObject(FAILURE_AUTO_SHARDING_FIELD.getPreferredName());
            failureIndices.autoShardingEvent.toXContent(builder, params);
            builder.endObject();
        }
        if (dataStreamOptions.isEmpty() == false) {
            builder.field(DATA_STREAM_OPTIONS_FIELD.getPreferredName());
            dataStreamOptions.toXContent(builder, params);
        }
        if (indexMode != null) {
            builder.field(INDEX_MODE.getPreferredName(), indexMode);
        }
        if (lifecycle != null) {
            builder.field(LIFECYCLE.getPreferredName());
            lifecycle.toXContent(builder, params, rolloverConfiguration, globalRetention, isInternal());
        }
        builder.field(ROLLOVER_ON_WRITE_FIELD.getPreferredName(), backingIndices.rolloverOnWrite);
        if (backingIndices.autoShardingEvent != null) {
            builder.startObject(AUTO_SHARDING_FIELD.getPreferredName());
            backingIndices.autoShardingEvent.toXContent(builder, params);
            builder.endObject();
        }
        builder.startObject(SETTINGS_FIELD.getPreferredName());
        this.settings.toXContent(builder, params);
        builder.endObject();

        String context = params.param(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_API);
        boolean binary = params.paramAsBoolean("binary", false);
        if (Metadata.CONTEXT_MODE_API.equals(context) || binary == false) {
            Map<String, Object> uncompressedMapping = XContentHelper.convertToMap(this.mappings.uncompressed(), true, XContentType.JSON)
                .v2();
            if (uncompressedMapping.isEmpty() == false) {
                builder.field(MAPPINGS_FIELD.getPreferredName());
                builder.map(uncompressedMapping);
            }
        } else {
            builder.field(MAPPINGS_FIELD.getPreferredName(), mappings.compressed());
        }

        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DataStream that = (DataStream) o;
        return name.equals(that.name)
            && generation == that.generation
            && Objects.equals(metadata, that.metadata)
            && Objects.equals(settings, that.settings)
            && Objects.equals(mappings, that.mappings)
            && hidden == that.hidden
            && system == that.system
            && replicated == that.replicated
            && allowCustomRouting == that.allowCustomRouting
            && indexMode == that.indexMode
            && Objects.equals(lifecycle, that.lifecycle)
            && Objects.equals(dataStreamOptions, that.dataStreamOptions)
            && Objects.equals(backingIndices, that.backingIndices)
            && Objects.equals(failureIndices, that.failureIndices);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            name,
            generation,
            metadata,
            settings,
            mappings,
            hidden,
            system,
            replicated,
            allowCustomRouting,
            indexMode,
            lifecycle,
            dataStreamOptions,
            backingIndices,
            failureIndices
        );
    }

    @Override
    public Index getWriteIndex(IndexRequest request, ProjectMetadata project) {
        if (request.opType() != DocWriteRequest.OpType.CREATE) {
            return getWriteIndex();
        }

        if (IndexMode.isTsdb(getIndexMode()) == false) {
            return getWriteIndex();
        }

        Instant timestamp = getTimeSeriesTimestamp(request);
        Index result = selectTimeSeriesWriteIndex(timestamp, project);
        if (result == null) {
            StringBuilder writableRanges = new StringBuilder();
            Instant earliestStartTime = null;
            for (Index index : getIndices()) {
                IndexMetadata metadata = project.index(index);
                Settings settings = metadata.getSettings();
                writableRanges.append('[')
                    .append(settings.get(IndexSettings.TIME_SERIES_START_TIME.getKey()))
                    .append(',')
                    .append(settings.get(IndexSettings.TIME_SERIES_END_TIME.getKey()))
                    .append(']');

                Instant startTime = metadata.getTimeSeriesStart();
                if (startTime != null && (earliestStartTime == null || startTime.isBefore(earliestStartTime))) {
                    earliestStartTime = startTime;
                }
            }
            String message = "the document timestamp ["
                + DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(timestamp)
                + "] is outside of ranges of currently writable indices ["
                + writableRanges
                + "]";

            // Rollover and range updates use the write index as the head of the time series.
            Instant endTime = project.index(getWriteIndex()).getTimeSeriesEnd();
            if (earliestStartTime == null || endTime == null) {
                throw new TimestampError(message);
            }
            TimestampOutOfBounds.Position position;
            if (timestamp.isBefore(earliestStartTime)) {
                position = TimestampOutOfBounds.Position.BEFORE_EARLIEST_RANGE;
            } else if (timestamp.isBefore(endTime) == false) {
                // The end time is exclusive, so a timestamp equal to it is out of bounds.
                position = TimestampOutOfBounds.Position.BEYOND_END_TIME;
            } else {
                position = TimestampOutOfBounds.Position.BETWEEN_RANGES;
            }
            throw new TimestampError(new TimestampOutOfBounds(timestamp, position), message);
        }
        return result;
    }

    /**
     * Parses and caches on the index request the timestamp when possible. Throws {@link TimestampError}
     * if there is any issue retrieving the timestamp.
     */
    public static Instant getTimeSeriesTimestamp(IndexRequest request) {
        if (request.getTimeSeriesTimestamp() != null) {
            return request.getTimeSeriesTimestamp();
        }
        Object rawTimestamp = request.getRawTimestamp();
        Instant timestamp = rawTimestamp != null
            ? getTimestampFromRawValue(rawTimestamp)
            : getTimestampFromParser(request.source(), request.getContentType());
        timestamp = getCanonicalTimestampBound(timestamp);
        request.setTimeSeriesTimestamp(timestamp);
        return timestamp;
    }

    @Override
    public DataStream getParentDataStream() {
        // a data stream cannot have a parent data stream
        return null;
    }

    public static final XContentParserConfiguration TS_EXTRACT_CONFIG = XContentParserConfiguration.EMPTY.withFiltering(
        null,
        Set.of(TIMESTAMP_FIELD_NAME),
        null,
        false
    );

    private static final DateFormatter TIMESTAMP_FORMATTER = DateFormatter.forPattern(
        "strict_date_optional_time_nanos||strict_date_optional_time||epoch_millis"
    );

    /**
     * Returns the indices created within the {@param maxIndexAge} interval. Note that this strives to cover
     * the entire {@param maxIndexAge} interval so one backing index created before the specified age will also
     * be return.
     */
    public static List<Index> getIndicesWithinMaxAgeRange(
        DataStream dataStream,
        Function<Index, IndexMetadata> indexProvider,
        TimeValue maxIndexAge,
        LongSupplier nowSupplier
    ) {
        final List<Index> dataStreamIndices = dataStream.getIndices();
        final long currentTimeMillis = nowSupplier.getAsLong();
        // Consider at least 1 index (including the write index) for cases where rollovers happen less often than maxIndexAge
        int firstIndexWithinAgeRange = Math.max(dataStreamIndices.size() - 2, 0);
        for (int i = 0; i < dataStreamIndices.size(); i++) {
            Index index = dataStreamIndices.get(i);
            final IndexMetadata indexMetadata = indexProvider.apply(index);
            final long indexAge = currentTimeMillis - indexMetadata.getCreationDate();
            if (indexAge < maxIndexAge.getMillis()) {
                // We need to consider the previous index too in order to cover the entire max-index-age range.
                firstIndexWithinAgeRange = i == 0 ? 0 : i - 1;
                break;
            }
        }
        return dataStreamIndices.subList(firstIndexWithinAgeRange, dataStreamIndices.size());
    }

    public static Instant getTimestampFromRawValue(Object rawTimestamp) {
        try {
            if (rawTimestamp instanceof Long lTimestamp) {
                return Instant.ofEpochMilli(lTimestamp);
            } else if (rawTimestamp instanceof String sTimestamp) {
                return DateFormatters.from(TIMESTAMP_FORMATTER.parse(sTimestamp), TIMESTAMP_FORMATTER.locale()).toInstant();
            } else {
                throw new TimestampError("timestamp [" + rawTimestamp + "] type [" + rawTimestamp.getClass() + "] error");
            }
        } catch (Exception e) {
            throw new TimestampError("Error get data stream timestamp field: " + e.getMessage(), e);
        }
    }

    private static Instant getTimestampFromParser(BytesReference source, XContentType xContentType) {
        try (XContentParser parser = XContentHelper.createParserNotCompressed(TS_EXTRACT_CONFIG, source, xContentType)) {
            ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
            ensureExpectedToken(XContentParser.Token.FIELD_NAME, parser.nextToken(), parser);
            return switch (parser.nextToken()) {
                case VALUE_STRING -> DateFormatters.from(TIMESTAMP_FORMATTER.parse(parser.text()), TIMESTAMP_FORMATTER.locale())
                    .toInstant();
                case VALUE_NUMBER -> Instant.ofEpochMilli(parser.longValue());
                default -> throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "Failed to parse object: expecting token of type [%s] or [%s] but found [%s]",
                        XContentParser.Token.VALUE_STRING,
                        XContentParser.Token.VALUE_NUMBER,
                        parser.currentToken()
                    )
                );
            };
        } catch (Exception e) {
            throw new TimestampError("Error extracting data stream timestamp field: " + e.getMessage(), e);
        }
    }

    /**
     * Resolve the index abstraction to a data stream. This handles alias resolution as well as data stream resolution. This does <b>NOT</b>
     * resolve a data stream by providing a concrete backing index.
     */
    public static DataStream resolveDataStream(IndexAbstraction indexAbstraction, ProjectMetadata project) {
        // We do not consider concrete indices - only data streams and data stream aliases.
        if (indexAbstraction == null || indexAbstraction.isDataStreamRelated() == false) {
            return null;
        }

        // Locate the write index for the abstraction, and check if it has a data stream associated with it.
        Index writeIndex = indexAbstraction.getWriteIndex();
        if (writeIndex == null) {
            return null;
        }
        IndexAbstraction writeAbstraction = project.getIndicesLookup().get(writeIndex.getName());
        return writeAbstraction.getParentDataStream();
    }

    /**
     * Modifies the passed Instant object to be used as a bound for a timestamp field in TimeSeries. It needs to be called in both backing
     * index construction (rollover) and index selection for doc insertion. Failure to do so may lead to errors due to document timestamps
     * exceeding the end time of the selected backing index for insertion.
     * @param time The initial Instant object that's used to generate the canonical time
     * @return A canonical Instant object to be used as a timestamp bound
     */
    public static Instant getCanonicalTimestampBound(Instant time) {
        return time.truncatedTo(ChronoUnit.SECONDS);
    }

    public static Builder builder(String name, List<Index> indices) {
        return new Builder(name, indices);
    }

    public static Builder builder(String name, DataStreamIndices backingIndices) {
        return new Builder(name, backingIndices);
    }

    public Builder copy() {
        return new Builder(this);
    }

    public static class DataStreamIndices {
        private final String namePrefix;
        private final List<Index> indices;
        private final boolean rolloverOnWrite;
        @Nullable
        private final DataStreamAutoShardingEvent autoShardingEvent;
        private Set<String> lookup;

        protected DataStreamIndices(
            String namePrefix,
            List<Index> indices,
            boolean rolloverOnWrite,
            DataStreamAutoShardingEvent autoShardingEvent
        ) {
            this.namePrefix = namePrefix;
            // The list of indices is expected to be an immutable list. We don't create an immutable copy here, as it might have
            // impact on the performance on some usages.
            this.indices = indices;
            this.rolloverOnWrite = rolloverOnWrite;
            this.autoShardingEvent = autoShardingEvent;

            assert getLookup().size() == indices.size() : "found duplicate index entries in " + indices;
        }

        private Set<String> getLookup() {
            if (lookup == null) {
                lookup = indices.stream().map(Index::getName).collect(Collectors.toSet());
            }
            return lookup;
        }

        public Index getWriteIndex() {
            return indices.get(indices.size() - 1);
        }

        public boolean containsIndex(String index) {
            return getLookup().contains(index);
        }

        private String generateName(String dataStreamName, long generation, long epochMillis) {
            return getDefaultIndexName(namePrefix, dataStreamName, generation, epochMillis);
        }

        public static Builder backingIndicesBuilder(List<Index> indices) {
            return new Builder(BACKING_INDEX_PREFIX, indices);
        }

        public static Builder failureIndicesBuilder(List<Index> indices) {
            return new Builder(FAILURE_STORE_PREFIX, indices);
        }

        public Builder copy() {
            return new Builder(this);
        }

        public List<Index> getIndices() {
            return indices;
        }

        public boolean isRolloverOnWrite() {
            return rolloverOnWrite;
        }

        public DataStreamAutoShardingEvent getAutoShardingEvent() {
            return autoShardingEvent;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            DataStreamIndices that = (DataStreamIndices) o;
            return rolloverOnWrite == that.rolloverOnWrite
                && Objects.equals(namePrefix, that.namePrefix)
                && Objects.equals(indices, that.indices)
                && Objects.equals(autoShardingEvent, that.autoShardingEvent);
        }

        @Override
        public int hashCode() {
            return Objects.hash(namePrefix, indices, rolloverOnWrite, autoShardingEvent);
        }

        public static class Builder {
            private final String namePrefix;
            private List<Index> indices;
            private boolean rolloverOnWrite = false;
            @Nullable
            private DataStreamAutoShardingEvent autoShardingEvent = null;

            private Builder(String namePrefix, List<Index> indices) {
                this.namePrefix = namePrefix;
                this.indices = indices;
            }

            private Builder(DataStreamIndices dataStreamIndices) {
                this.namePrefix = dataStreamIndices.namePrefix;
                this.indices = dataStreamIndices.indices;
                this.rolloverOnWrite = dataStreamIndices.rolloverOnWrite;
                this.autoShardingEvent = dataStreamIndices.autoShardingEvent;
            }

            /**
             * Set the list of indices. We always create an immutable copy as that's what the constructor expects.
             */
            public Builder setIndices(List<Index> indices) {
                this.indices = List.copyOf(indices);
                return this;
            }

            public Builder setRolloverOnWrite(boolean rolloverOnWrite) {
                this.rolloverOnWrite = rolloverOnWrite;
                return this;
            }

            public Builder setAutoShardingEvent(DataStreamAutoShardingEvent autoShardingEvent) {
                this.autoShardingEvent = autoShardingEvent;
                return this;
            }

            public DataStreamIndices build() {
                return new DataStreamIndices(namePrefix, indices, rolloverOnWrite, autoShardingEvent);
            }
        }
    }

    public static class Builder {
        private LongSupplier timeProvider = System::currentTimeMillis;
        private String name;
        private long generation = 1;
        @Nullable
        private Map<String, Object> metadata = null;
        private Settings settings = Settings.EMPTY;
        private CompressedXContent mappings = EMPTY_MAPPINGS;
        private boolean hidden = false;
        private boolean replicated = false;
        private boolean system = false;
        private boolean allowCustomRouting = false;
        @Nullable
        private IndexMode indexMode = null;
        @Nullable
        private DataStreamLifecycle lifecycle = null;
        private DataStreamOptions dataStreamOptions = DataStreamOptions.EMPTY;
        private DataStreamIndices backingIndices;
        private DataStreamIndices failureIndices = DataStreamIndices.failureIndicesBuilder(List.of()).build();

        private Builder(String name, List<Index> indices) {
            this(name, DataStreamIndices.backingIndicesBuilder(indices).build());
        }

        private Builder(String name, DataStreamIndices backingIndices) {
            this.name = name;
            assert backingIndices.indices.isEmpty() == false : "Cannot create data stream with empty backing indices";
            this.backingIndices = backingIndices;
        }

        private Builder(DataStream dataStream) {
            timeProvider = dataStream.timeProvider;
            name = dataStream.name;
            generation = dataStream.generation;
            metadata = dataStream.metadata;
            settings = dataStream.settings;
            mappings = dataStream.mappings;
            hidden = dataStream.hidden;
            replicated = dataStream.replicated;
            system = dataStream.system;
            allowCustomRouting = dataStream.allowCustomRouting;
            indexMode = dataStream.indexMode;
            lifecycle = dataStream.lifecycle;
            dataStreamOptions = dataStream.dataStreamOptions;
            backingIndices = dataStream.backingIndices;
            failureIndices = dataStream.failureIndices;
        }

        public Builder setTimeProvider(LongSupplier timeProvider) {
            this.timeProvider = timeProvider;
            return this;
        }

        public Builder setName(String name) {
            this.name = name;
            return this;
        }

        public Builder setGeneration(long generation) {
            this.generation = generation;
            return this;
        }

        public Builder setMetadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public Builder setSettings(Settings settings) {
            this.settings = settings;
            return this;
        }

        public Builder setMappings(CompressedXContent mappings) {
            this.mappings = mappings;
            return this;
        }

        public Builder setHidden(boolean hidden) {
            this.hidden = hidden;
            return this;
        }

        public Builder setReplicated(boolean replicated) {
            this.replicated = replicated;
            return this;
        }

        public Builder setSystem(boolean system) {
            this.system = system;
            return this;
        }

        public Builder setAllowCustomRouting(boolean allowCustomRouting) {
            this.allowCustomRouting = allowCustomRouting;
            return this;
        }

        public Builder setIndexMode(IndexMode indexMode) {
            this.indexMode = indexMode;
            return this;
        }

        public Builder setLifecycle(DataStreamLifecycle lifecycle) {
            this.lifecycle = lifecycle;
            return this;
        }

        public Builder setDataStreamOptions(DataStreamOptions dataStreamOptions) {
            this.dataStreamOptions = dataStreamOptions;
            return this;
        }

        public Builder setBackingIndices(DataStreamIndices backingIndices) {
            assert backingIndices.indices.isEmpty() == false : "Cannot create data stream with empty backing indices";
            this.backingIndices = backingIndices;
            return this;
        }

        public Builder setFailureIndices(DataStreamIndices failureIndices) {
            this.failureIndices = failureIndices;
            return this;
        }

        public Builder setDataStreamIndices(boolean targetFailureStore, DataStreamIndices indices) {
            if (targetFailureStore) {
                setFailureIndices(indices);
            } else {
                setBackingIndices(indices);
            }
            return this;
        }

        public DataStream build() {
            return new DataStream(
                name,
                generation,
                metadata,
                settings,
                mappings,
                hidden,
                replicated,
                system,
                timeProvider,
                allowCustomRouting,
                indexMode,
                lifecycle,
                dataStreamOptions,
                backingIndices,
                failureIndices
            );
        }
    }

    /**
     * This is a specialised error to capture that a document does not have a valid timestamp
     * to index a document. It is mainly applicable for TSDS data streams because they need the timestamp
     * to determine the write index.
     */
    public static class TimestampError extends IllegalArgumentException {

        @Nullable
        private final TimestampOutOfBounds outOfBounds;

        public TimestampError(String message, Exception cause) {
            super(message, cause);
            this.outOfBounds = null;
        }

        public TimestampError(String message) {
            this(null, message);
        }

        private TimestampError(@Nullable TimestampOutOfBounds outOfBounds, String message) {
            super(message);
            this.outOfBounds = outOfBounds;
        }

        /**
         * Returns routing details when a parsed timestamp falls outside the configured writable ranges.
         */
        @Nullable
        public TimestampOutOfBounds outOfBounds() {
            return outOfBounds;
        }
    }

    /**
     * Describes where an unroutable timestamp falls relative to the writable ranges while preserving the timestamp error type.
     */
    public record TimestampOutOfBounds(Instant timestamp, Position position) {
        /** The position of the rejected timestamp relative to the writable ranges. */
        public enum Position {
            BEFORE_EARLIEST_RANGE,
            BETWEEN_RANGES,
            BEYOND_END_TIME
        }
    }

    public enum DatastreamIndexTypes {
        BACKING_INDICES,
        FAILURE_INDICES,
        ALL
    }

    public enum LifecycleManagedBy {
        ILM,
        DLM,
        UNMANAGED
    }

}
