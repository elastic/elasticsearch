/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.datastreams;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.MapperTestUtils;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.metadata.DataStreamTestHelper.createFirstBackingIndex;
import static org.elasticsearch.cluster.metadata.DataStreamTestHelper.newInstance;
import static org.elasticsearch.common.settings.Settings.EMPTY;
import static org.elasticsearch.common.settings.Settings.builder;
import static org.elasticsearch.datastreams.DataStreamsPlugin.LOOK_AHEAD_TIME_DEFAULT;
import static org.elasticsearch.datastreams.DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL_DEFAULT;
import static org.elasticsearch.datastreams.TimeSeriesIndexSettingsProvider.FORMATTER;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class TimeSeriesIndexSettingsProviderTests extends ESTestCase {

    private static final TimeValue DEFAULT_LOOK_BACK_TIME = TimeValue.timeValueHours(2);
    private static final TimeValue DEFAULT_LOOK_AHEAD_TIME = TimeValue.timeValueMinutes(LOOK_AHEAD_TIME_DEFAULT);
    private static final TimeValue DEFAULT_POLL_INTERVAL = TimeValue.timeValueMinutes(TIME_SERIES_POLL_INTERVAL_DEFAULT);

    TimeSeriesIndexSettingsProvider provider;
    private boolean indexDimensionsTsidStrategyEnabledSetting;
    private boolean expectedIndexDimensionsTsidOptimizationEnabled;
    private IndexVersion indexVersion;
    private boolean expectedDisabledSequenceNumbers;
    private boolean expectedSyntheticId;
    private boolean expectedCombineDynamicUpdates;

    @Before
    public void setup() {
        provider = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            EMPTY,
            newClusterSettings(Settings.EMPTY)
        );
        if (randomBoolean()) {
            indexVersion = IndexVersion.current();
        } else if (randomBoolean()) {
            indexVersion = IndexVersionUtils.randomVersionBetween(IndexVersions.TSID_CREATED_DURING_ROUTING, IndexVersion.current());
        } else {
            indexVersion = IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.TSID_CREATED_DURING_ROUTING);
        }
        expectedDisabledSequenceNumbers = indexVersion.onOrAfter(IndexVersions.TIME_SERIES_DISABLE_SEQUENCE_NUMBERS_DEFAULT);
        expectedSyntheticId = indexVersion.onOrAfter(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_DEFAULT_PROD);
        expectedCombineDynamicUpdates = indexVersion.onOrAfter(IndexVersions.TIME_SERIES_COMBINE_DYNAMIC_UPDATES_DEFAULT);
        indexDimensionsTsidStrategyEnabledSetting = usually();
        expectedIndexDimensionsTsidOptimizationEnabled = indexDimensionsTsidStrategyEnabledSetting
            && indexVersion.onOrAfter(IndexVersions.TSID_CREATED_DURING_ROUTING);
    }

    int maybeAdjustIndexSettingCount(int baseCount) {
        // Adjust count independently: DISABLE_SEQUENCE_NUMBERS and SYNTHETIC_ID use different version thresholds
        // (TIME_SERIES_DISABLE_SEQUENCE_NUMBERS_DEFAULT and TIME_SERIES_USE_SYNTHETIC_ID_DEFAULT_PROD respectively)
        int count = baseCount;
        if (expectedDisabledSequenceNumbers) {
            count++;
        }
        if (expectedSyntheticId) {
            count++;
        }
        if (expectedCombineDynamicUpdates) {
            count++;
        }
        return count;
    }

    public void testGetAdditionalIndexSettings() throws Exception {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Settings settings = Settings.builder()
            .put("index.dimensions_tsid_strategy_enabled", indexDimensionsTsidStrategyEnabledSetting)
            .build();
        String mapping = """
            {
                "_doc": {
                    "properties": {
                        "field1": {
                            "type": "long"
                        },
                        "field2": {
                            "type": "keyword"
                        },
                        "field3": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field4": {
                            "type": "long",
                            "time_series_dimension": true
                        },
                        "field5": {
                            "type": "ip",
                            "time_series_dimension": true
                        },
                        "field6": {
                            "type": "boolean",
                            "time_series_dimension": true
                        }
                    }
                }
            }
            """;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent(mapping)),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedIndexDimensionsTsidOptimizationEnabled) {
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), containsInAnyOrder("field3", "field4", "field5", "field6"));
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), empty());
        } else {
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("field3", "field4", "field5", "field6"));
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        }
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsIndexRoutingPathAlreadyDefined() throws Exception {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Settings settings = builder().putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field2").build();
        String mapping = """
            {
                "_doc": {
                    "properties": {
                        "field1": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field2": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field3": {
                            "type": "keyword",
                            "time_series_dimension": true
                        }
                    }
                }
            }
            """;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent(mapping)),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(3)));
        assertThat(result.get(IndexSettings.MODE.getKey()), equalTo("time_series"));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsMappingsMerging() throws Exception {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Settings settings = Settings.builder()
            .put("index.dimensions_tsid_strategy_enabled", indexDimensionsTsidStrategyEnabledSetting)
            .build();
        String mapping1 = """
            {
                "_doc": {
                    "properties": {
                        "field1": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field2": {
                            "type": "keyword",
                            "time_series_dimension": true
                        }
                    }
                }
            }
            """;
        String mapping2 = """
            {
                "_doc": {
                    "properties": {
                        "field3": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field4": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        String mapping3 = """
            {
                "_doc": {
                    "properties": {
                        "field2": {
                            "type": "keyword",
                            "time_series_dimension": false
                        },
                        "field5": {
                            "type": "long"
                        }
                    }
                }
            }
            """;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent(mapping1), new CompressedXContent(mapping2), new CompressedXContent(mapping3)),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedIndexDimensionsTsidOptimizationEnabled) {
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), containsInAnyOrder("field1", "field3"));
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), empty());
        } else {
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("field1", "field3"));
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        }
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsNoMappings() {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Settings settings = Settings.EMPTY;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(3)));
        assertThat(result.get(IndexSettings.MODE.getKey()), equalTo("time_series"));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsLookAheadTime() throws Exception {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        TimeValue lookAheadTime = TimeValue.timeValueMinutes(30);
        Settings settings = builder().put("index.mode", "time_series").put("index.look_ahead_time", lookAheadTime.getStringRep()).build();
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent("{}")),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(3)));
        assertThat(result.get(IndexSettings.MODE.getKey()), equalTo("time_series"));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(lookAheadTime.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    /**
     * The poll interval setting is registered by {@link DataStreamsPlugin}, so it is not part of the built-in cluster settings.
     */
    private static ClusterSettings newClusterSettings(Settings nodeSettings) {
        return new ClusterSettings(nodeSettings, Set.of(DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL));
    }

    public void testPollIntervalFromNodeSettings() throws Exception {
        TimeValue pollInterval = TimeValue.timeValueMinutes(7);
        Settings nodeSettings = Settings.builder().put(DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL.getKey(), pollInterval).build();
        var providerWithPollInterval = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            nodeSettings,
            newClusterSettings(nodeSettings)
        );
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        assertThat(
            endTimeOfFirstBackingIndex(providerWithPollInterval, now),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + pollInterval.getMillis()))
        );
    }

    public void testPollIntervalIsUpdatedDynamically() throws Exception {
        ClusterSettings clusterSettings = newClusterSettings(Settings.EMPTY);
        var watchingProvider = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.EMPTY,
            clusterSettings
        );
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        assertThat(
            endTimeOfFirstBackingIndex(watchingProvider, now),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );

        for (TimeValue updated : List.of(TimeValue.timeValueMinutes(1), TimeValue.timeValueMinutes(10))) {
            clusterSettings.applySettings(Settings.builder().put(DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL.getKey(), updated).build());
            assertThat(
                endTimeOfFirstBackingIndex(watchingProvider, now),
                equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + updated.getMillis()))
            );
        }

        // Removing the dynamic value falls back to the default
        clusterSettings.applySettings(Settings.EMPTY);
        assertThat(
            endTimeOfFirstBackingIndex(watchingProvider, now),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
    }

    public void testUpdatedPollIntervalAppliesToRollover() throws Exception {
        ClusterSettings clusterSettings = newClusterSettings(Settings.EMPTY);
        var watchingProvider = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.EMPTY,
            clusterSettings
        );
        TimeValue updated = TimeValue.timeValueMinutes(randomIntBetween(4, 10));
        clusterSettings.applySettings(Settings.builder().put(DataStreamsPlugin.TIME_SERIES_POLL_INTERVAL.getKey(), updated).build());

        String dataStreamName = "logs-app1";
        Instant sixHoursAgo = Instant.now().minus(6, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS);
        Instant currentEnd = sixHoursAgo.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis());
        ProjectMetadata projectMetadata = DataStreamTestHelper.getProjectWithDataStream(
            randomProjectIdOrDefault(),
            dataStreamName,
            List.of(new Tuple<>(sixHoursAgo, currentEnd))
        );
        Instant now = sixHoursAgo.plus(6, ChronoUnit.HOURS);
        Settings.Builder additionalSettings = builder();
        watchingProvider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            Settings.EMPTY,
            List.of(new CompressedXContent("{}")),
            indexVersion,
            additionalSettings
        );
        assertThat(
            additionalSettings.build().get(IndexSettings.TIME_SERIES_END_TIME.getKey()),
            equalTo(FORMATTER.format(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + updated.getMillis())))
        );
    }

    private Instant endTimeOfFirstBackingIndex(TimeSeriesIndexSettingsProvider tsdbProvider, Instant now) throws IOException {
        String dataStreamName = "logs-app1";
        Settings.Builder additionalSettings = builder();
        tsdbProvider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.EMPTY,
            List.of(new CompressedXContent("{}")),
            indexVersion,
            additionalSettings
        );
        // The index.time_series.end_time setting requires index.mode to be set to time_series to be read
        return IndexSettings.TIME_SERIES_END_TIME.get(builder().put(additionalSettings.build()).put("index.mode", "time_series").build());
    }

    public void testGetAdditionalIndexSettingsLookBackTime() throws Exception {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        TimeValue lookBackTime = TimeValue.timeValueHours(12);
        Settings settings = builder().put("index.mode", "time_series").put("index.look_back_time", lookBackTime.getStringRep()).build();
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent("{}")),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(3)));
        assertThat(result.get(IndexSettings.MODE.getKey()), equalTo("time_series"));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(lookBackTime.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsDataStreamAlreadyCreated() throws Exception {
        String dataStreamName = "logs-app1";

        Instant sixHoursAgo = Instant.now().minus(6, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS);
        Instant currentEnd = sixHoursAgo.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis());
        ProjectMetadata projectMetadata = DataStreamTestHelper.getProjectWithDataStream(
            randomProjectIdOrDefault(),
            dataStreamName,
            List.of(new Tuple<>(sixHoursAgo, currentEnd))
        );

        Instant now = sixHoursAgo.plus(6, ChronoUnit.HOURS);
        Settings settings = Settings.EMPTY;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent("{}")),
            indexVersion,
            additionalSettings
        );
        var result = additionalSettings.build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(2)));
        assertThat(result.get(IndexSettings.TIME_SERIES_START_TIME.getKey()), equalTo(FORMATTER.format(currentEnd)));
        assertThat(
            result.get(IndexSettings.TIME_SERIES_END_TIME.getKey()),
            equalTo(FORMATTER.format(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis())))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGetAdditionalIndexSettingsDataStreamAlreadyCreatedTimeSettingsMissing() {
        String dataStreamName = "logs-app1";
        Instant twoHoursAgo = Instant.now().minus(4, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MILLIS);
        ProjectMetadata.Builder projectBuilder = ProjectMetadata.builder(
            DataStreamTestHelper.getProjectWithDataStreams(
                List.of(Tuple.tuple(dataStreamName, 1)),
                List.of(),
                twoHoursAgo.toEpochMilli(),
                builder().build(),
                1
            )
        );
        DataStream ds = projectBuilder.dataStream(dataStreamName);
        projectBuilder.put(ds.copy().setIndexMode(IndexMode.TIME_SERIES).build());
        ProjectMetadata projectMetadata = projectBuilder.build();

        Instant now = twoHoursAgo.plus(2, ChronoUnit.HOURS);
        Settings settings = Settings.EMPTY;
        Exception e = expectThrows(
            IllegalStateException.class,
            () -> provider.provideAdditionalSettings(
                DataStream.getDefaultBackingIndexName(dataStreamName, 1),
                dataStreamName,
                IndexMode.TIME_SERIES,
                false,
                projectMetadata,
                now,
                settings,
                null,
                indexVersion,
                builder()
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(
                Strings.format(
                    "backing index [%s] in tsdb mode doesn't have the [index.time_series.end_time] index setting",
                    DataStream.getDefaultBackingIndexName(dataStreamName, 1, twoHoursAgo.toEpochMilli())
                )
            )
        );
    }

    public void testGetAdditionalIndexSettingsNonTsdbTemplate() {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";

        Settings settings = Settings.EMPTY;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            null,
            false,
            projectMetadata,
            Instant.ofEpochMilli(1L),
            settings,
            null,
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        assertThat(result.size(), equalTo(0));
    }

    public void testGetAdditionalIndexSettingsMigrateToTsdb() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String dataStreamName = "logs-app1";
        IndexMetadata idx = createFirstBackingIndex(dataStreamName).build();
        DataStream existingDataStream = newInstance(dataStreamName, List.of(idx.getIndex()));
        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .dataStreams(Map.of(dataStreamName, existingDataStream), Map.of())
            .build();

        Settings settings = Settings.EMPTY;
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 2),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        result = builder().put(result).put("index.mode", "time_series").build();
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(3)));
        assertThat(result.get(IndexSettings.MODE.getKey()), equalTo("time_series"));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    // We do not break the index settings provider here, we rely on the rollover to reject this.
    public void testGetAdditionalIndexSettingsDuringInvalidMigrationToTsdb() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String dataStreamName = "logs-app1";
        IndexMetadata idx = createFirstBackingIndex(dataStreamName).build();
        IndexMode unsupportedIndexMode = randomValueOtherThanMany(
            mode -> mode.equals(IndexMode.TIME_SERIES) || mode.equals(IndexMode.STANDARD),
            () -> randomFrom(IndexMode.values())
        );
        DataStream existingDataStream = newInstance(dataStreamName, List.of(idx.getIndex())).copy()
            .setIndexMode(unsupportedIndexMode)
            .build();
        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .dataStreams(Map.of(dataStreamName, existingDataStream), Map.of())
            .build();

        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 2),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            Settings.EMPTY,
            List.of(),
            indexVersion,
            additionalSettings
        );
        assertThat(additionalSettings.build(), equalTo(EMPTY));
    }

    public void testGetAdditionalIndexSettingsDowngradeFromTsdb() {
        String dataStreamName = "logs-app1";
        Instant twoHoursAgo = Instant.now().minus(4, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MILLIS);
        ProjectMetadata projectMetadata = DataStreamTestHelper.getProjectWithDataStreams(
            List.of(Tuple.tuple(dataStreamName, 1)),
            List.of(),
            twoHoursAgo.toEpochMilli(),
            builder().build(),
            1
        );

        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 2),
            dataStreamName,
            null,
            false,
            projectMetadata,
            Instant.ofEpochMilli(1L),
            Settings.EMPTY,
            List.of(),
            indexVersion,
            additionalSettings
        );
        Settings result = additionalSettings.build();
        assertThat(result.size(), equalTo(0));
    }

    public void testGenerateRoutingPathFromDynamicTemplate() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "labels": {
                                "path_match": "prometheus.labels.*",
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host": {
                            "properties": {
                                "id": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;

        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("host.id", "prometheus.labels.*"));
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGenerateRoutingPathFromDynamicTemplateWithMultiplePathMatchEntries() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "labels": {
                                "path_match": ["xprometheus.labels.*", "yprometheus.labels.*"],
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host": {
                            "properties": {
                                "id": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        assertThat(
            IndexMetadata.INDEX_ROUTING_PATH.get(result),
            containsInAnyOrder("host.id", "xprometheus.labels.*", "yprometheus.labels.*")
        );
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGenerateRoutingPathFromDynamicTemplateWithMultiplePathMatchEntriesMultiFields() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "labels": {
                                "path_match": ["xprometheus.labels.*", "yprometheus.labels.*"],
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true,
                                    "fields": {
                                      "text": {
                                        "type": "text"
                                      }
                                    }
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host": {
                            "properties": {
                                "id": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        assertThat(
            IndexMetadata.INDEX_ROUTING_PATH.get(result),
            containsInAnyOrder("host.id", "xprometheus.labels.*", "yprometheus.labels.*")
        );
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGenerateRoutingPathFromDynamicTemplate_templateWithNoPathMatch() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "labels": {
                                "path_match": "prometheus.labels.*",
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        {
                            "strings_as_keyword": {
                                "match_mapping_type": "string",
                                "mapping": {
                                    "type": "keyword",
                                    "ignore_above": 1024
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host": {
                            "properties": {
                                "id": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("host.id", "prometheus.labels.*"));
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGenerateNonDimensionDynamicTemplate() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "strings_as_keyword": {
                                "match_mapping_type": "string",
                                "mapping": {
                                    "type": "keyword",
                                    "ignore_above": 1024,
                                    "time_series_dimension": false
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host.id": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedIndexDimensionsTsidOptimizationEnabled) {
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), containsInAnyOrder("host.id"));
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), empty());
        } else {
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("host.id"));
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        }
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testGenerateRoutingPathFromDynamicTemplate_nonKeywordTemplate() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "docker.cpu.core.*.pct": {
                                "path_match": "docker.cpu.core.*.pct",
                                "mapping": {
                                    "coerce": true,
                                    "type": "float"
                                }
                            }
                        },
                        {
                            "labels": {
                                "path_match": "prometheus.labels.*",
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        }
                    ],
                    "properties": {
                        "host": {
                            "properties": {
                                "id": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
    }

    public void testGenerateRoutingPathFromPassThroughObject() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "properties": {
                        "labels": {
                            "type": "passthrough",
                            "time_series_dimension": true,
                            "priority": 2,
                             "properties": {
                                "label1": {
                                    "type": "keyword"
                                }
                             }
                        },
                        "metrics": {
                            "type": "passthrough",
                            "priority": 1
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        if (expectedIndexDimensionsTsidOptimizationEnabled) {
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), containsInAnyOrder("labels.*"));
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), empty());
        } else {
            assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("labels.*"));
            assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        }
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testDynamicTemplatePrecedence() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "no_dimension_labels": {
                                "path_match": "labels.host_ip",
                                "mapping": {
                                    "type": "keyword"
                                }
                            }
                        },
                        {
                            "labels": {
                                "path_match": "labels.*",
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        }
                    ]
                }
            }
            """;
        Settings result = generateTsdbSettings(mapping, now);
        assertThat(result.size(), equalTo(maybeAdjustIndexSettingCount(4)));
        assertThat(IndexSettings.MODE.get(result), equalTo(IndexMode.TIME_SERIES));
        assertThat(IndexSettings.TIME_SERIES_START_TIME.get(result), equalTo(now.minusMillis(DEFAULT_LOOK_BACK_TIME.getMillis())));
        assertThat(
            IndexSettings.TIME_SERIES_END_TIME.get(result),
            equalTo(now.plusMillis(DEFAULT_LOOK_AHEAD_TIME.getMillis() + DEFAULT_POLL_INTERVAL.getMillis()))
        );
        // labels.host_ip is not a dimension because it matches the first template which does not have time_series_dimension:true
        // we can't use index.dimensions as it would add non-dimension fields to the tsid
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), empty());
        assertThat(IndexMetadata.INDEX_ROUTING_PATH.get(result), containsInAnyOrder("labels.*"));
        if (expectedDisabledSequenceNumbers) {
            assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(result), equalTo(true));
        }
    }

    public void testAddNewDimension() throws Exception {
        String newMapping = """
            {
                "_doc": {
                    "properties": {
                        "field1": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field2": {
                            "type": "keyword",
                            "time_series_dimension": true
                        }
                    }
                }
            }
            """;
        Settings result = onUpdateMappings("field1", "field1", newMapping);
        assertThat(result.size(), equalTo(1));
        assertThat(IndexMetadata.INDEX_DIMENSIONS.get(result), containsInAnyOrder("field1", "field2"));
    }

    public void testAddNewDimensionIndexDimensionsUnset() throws Exception {
        String newMapping = """
            {
                "_doc": {
                    "properties": {
                        "field1": {
                            "type": "keyword",
                            "time_series_dimension": true
                        },
                        "field2": {
                            "type": "keyword",
                            "time_series_dimension": true
                        }
                    }
                }
            }
            """;
        Settings result = onUpdateMappings("field1", null, newMapping);
        assertThat(result.size(), equalTo(0));
    }

    public void testAddPassthroughChildField() throws Exception {
        String mapping = """
            {
                "_doc": {
                    "properties": {
                        "labels": {
                            "type": "passthrough",
                            "time_series_dimension": true,
                            "priority": 2,
                             "properties": {
                                "label1": {
                                    "type": "keyword"
                                }
                             }
                        },
                        "metrics": {
                            "type": "passthrough",
                            "priority": 1
                        },
                        "another_field": {
                            "type": "keyword"
                        }
                    }
                }
            }
            """;
        // the new labels.label1 field already matches labels.*, so no change
        Settings result = onUpdateMappings("labels.*", "labels.*", mapping);
        assertThat(result.size(), equalTo(0));
    }

    public void testAddDynamicTemplate() throws Exception {
        String mapping = """
            {
                "_doc": {
                    "dynamic_templates": [
                        {
                            "string_as_dimensions": {
                                "match_mapping_type": "string",
                                "mapping": {
                                    "type": "keyword",
                                    "time_series_dimension": true
                                }
                            }
                        }
                    ],
                    "properties": {
                        "labels": {
                            "type": "passthrough",
                            "time_series_dimension": true,
                            "priority": 1
                        }
                    }
                }
            }
            """;
        // we don't support index.dimensions with dynamic templates so we'll unset index.dimensions
        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> onUpdateMappings(null, "labels.*", mapping)
        );
        assertThat(
            exception.getMessage(),
            equalTo(
                "Cannot add dynamic templates that define dimension fields on an existing index with index.dimensions. "
                    + "Please change the index template and roll over the data stream "
                    + "instead of modifying the mappings of the backing indices."
            )
        );
    }

    private Settings generateTsdbSettings(String mapping, Instant now) throws IOException {
        ProjectMetadata projectMetadata = emptyProject();
        String dataStreamName = "logs-app1";
        Settings settings = Settings.builder()
            .put("index.dimensions_tsid_strategy_enabled", indexDimensionsTsidStrategyEnabledSetting)
            .build();

        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            projectMetadata,
            now,
            settings,
            List.of(new CompressedXContent(mapping)),
            indexVersion,
            additionalSettings
        );
        var result = additionalSettings.build();
        // The index.time_series.end_time setting requires index.mode to be set to time_series adding it here so that we read this setting:
        // (in production the index.mode setting is usually provided in an index or component template)
        return builder().put(result).put("index.mode", "time_series").build();
    }

    private Settings onUpdateMappings(String routingPath, String dimensions, String newMapping) throws IOException {
        String dataStreamName = "logs-app1";
        Settings.Builder currentSettings = Settings.builder()
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), routingPath)
            .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), dimensions)
            .put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion)
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES);

        IndexMetadata im = IndexMetadata.builder(DataStream.getDefaultBackingIndexName(dataStreamName, 1))
            .settings(currentSettings)
            .build();

        DocumentMapper documentMapper;
        MapperService mapperService = MapperTestUtils.newMapperService(
            xContentRegistry(),
            createTempDir(),
            im.getSettings(),
            im.getIndex().getName()
        );
        try (mapperService) {
            mapperService.merge(
                MapperService.SINGLE_MAPPING_NAME,
                List.of(new CompressedXContent(newMapping)),
                MapperService.MergeReason.INDEX_TEMPLATE
            );
            documentMapper = mapperService.documentMapper();
        }
        Settings.Builder additionalSettings = builder();
        provider.onUpdateMappings(im, documentMapper, additionalSettings);
        return additionalSettings.build();
    }

    public void testClusterSettingsDefineSeqNoDisabledDefault() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TIME_SERIES_DISABLE_SEQUENCE_NUMBERS_DEFAULT,
            IndexVersion.current()
        );
        String dataStreamName = "metrics-app1";

        // With seq_no_disabled=false, the provider must NOT set index.disable_sequence_numbers
        TimeSeriesIndexSettingsProvider providerWithSeqNoEnabled = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.builder().put(TimeSeriesIndexSettingsProvider.SUPPORT_SEQ_NO_DISABLED.getKey(), false).build(),
            newClusterSettings(Settings.EMPTY)
        );
        Settings.Builder additionalSettings = builder();
        providerWithSeqNoEnabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.EMPTY,
            List.of(),
            version,
            additionalSettings
        );
        assertFalse(additionalSettings.build().hasValue(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey()));

        // With seq_no_disabled=true (default), the provider must set index.disable_sequence_numbers=true
        TimeSeriesIndexSettingsProvider providerWithSeqNoDisabled = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.builder().put(TimeSeriesIndexSettingsProvider.SUPPORT_SEQ_NO_DISABLED.getKey(), true).build(),
            newClusterSettings(Settings.EMPTY)
        );
        additionalSettings = builder();
        providerWithSeqNoDisabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.EMPTY,
            List.of(),
            version,
            additionalSettings
        );
        assertThat(IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(additionalSettings.build()), equalTo(true));

        // When index.disable_sequence_numbers is explicitly set in the template, the cluster setting must not override it
        additionalSettings = builder();
        providerWithSeqNoDisabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.builder().put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), false).build(),
            List.of(),
            version,
            additionalSettings
        );
        assertFalse(additionalSettings.build().hasValue(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey()));
    }

    public void testClusterSettingsDefineSyntheticIdEnabledDefault() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_DEFAULT_PROD,
            IndexVersion.current()
        );
        String dataStreamName = "metrics-app1";

        // With synthetic_id_enabled=false, the provider must set index.mapping.synthetic_id=false
        TimeSeriesIndexSettingsProvider providerWithSyntheticIdDisabled = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.builder().put(TimeSeriesIndexSettingsProvider.SUPPORT_SYNTHETIC_ID.getKey(), false).build(),
            newClusterSettings(Settings.EMPTY)
        );
        Settings.Builder additionalSettings = builder();
        providerWithSyntheticIdDisabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.EMPTY,
            List.of(),
            version,
            additionalSettings
        );
        assertThat(additionalSettings.build().getAsBoolean(IndexSettings.SYNTHETIC_ID.getKey(), true), equalTo(false));

        // With synthetic_id_enabled=true (default), the provider must set index.mapping.synthetic_id=true
        TimeSeriesIndexSettingsProvider providerWithSyntheticIdEnabled = TimeSeriesIndexSettingsProvider.create(
            im -> MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), im.getSettings(), im.getIndex().getName()),
            Settings.builder().put(TimeSeriesIndexSettingsProvider.SUPPORT_SYNTHETIC_ID.getKey(), true).build(),
            newClusterSettings(Settings.EMPTY)
        );
        additionalSettings = builder();
        providerWithSyntheticIdEnabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.EMPTY,
            List.of(),
            version,
            additionalSettings
        );
        assertThat(additionalSettings.build().getAsBoolean(IndexSettings.SYNTHETIC_ID.getKey(), false), equalTo(true));

        // When index.mapping.synthetic_id is explicitly set in the template, the cluster setting must not override it
        additionalSettings = builder();
        providerWithSyntheticIdEnabled.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            IndexMode.TIME_SERIES,
            false,
            emptyProject(),
            now,
            Settings.builder().put(IndexSettings.SYNTHETIC_ID.getKey(), false).build(),
            List.of(),
            version,
            additionalSettings
        );
        assertFalse(additionalSettings.build().hasValue(IndexSettings.SYNTHETIC_ID.getKey()));
    }

    public void testCombineDynamicUpdatesDefault() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String dataStreamName = "metrics-app1";
        String key = MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey();

        // enabled on the time series indices of clusters whose nodes all support it
        IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TIME_SERIES_COMBINE_DYNAMIC_UPDATES_DEFAULT,
            IndexVersion.current()
        );
        assertThat(combineDynamicUpdates(dataStreamName, IndexMode.TIME_SERIES, now, Settings.EMPTY, version), equalTo("true"));

        // a value of the template or of the request is kept
        Settings explicit = Settings.builder().put(key, randomBoolean()).build();
        assertThat(combineDynamicUpdates(dataStreamName, IndexMode.TIME_SERIES, now, explicit, version), nullValue());

        // not enabled on other indices
        assertThat(combineDynamicUpdates(dataStreamName, null, now, Settings.EMPTY, version), nullValue());

        // not enabled while the cluster has nodes that don't support it
        IndexVersion previous = IndexVersionUtils.randomPreviousCompatibleVersion(
            IndexVersions.TIME_SERIES_COMBINE_DYNAMIC_UPDATES_DEFAULT
        );
        assertThat(combineDynamicUpdates(dataStreamName, IndexMode.TIME_SERIES, now, Settings.EMPTY, previous), nullValue());
    }

    private String combineDynamicUpdates(
        String dataStreamName,
        IndexMode templateIndexMode,
        Instant now,
        Settings settings,
        IndexVersion version
    ) {
        Settings.Builder additionalSettings = builder();
        provider.provideAdditionalSettings(
            DataStream.getDefaultBackingIndexName(dataStreamName, 1),
            dataStreamName,
            templateIndexMode,
            false,
            emptyProject(),
            now,
            settings,
            List.of(),
            version,
            additionalSettings
        );
        return additionalSettings.build().get(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey());
    }

}
