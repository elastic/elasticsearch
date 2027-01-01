/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.MapperTestUtils;
import org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat;
import org.elasticsearch.index.codec.postings.ES812PostingsFormat;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.index.codec.tsdb.es95.ES95TSDBDocValuesFormat;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContext;
import org.elasticsearch.index.codec.tsdb.pipeline.MetricRole;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineConfig;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.tsdb.pipeline.StaticPipelineConfigResolver;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SliceIdFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class PerFieldMapperCodecTests extends ESTestCase {

    private static final String METRIC_MAPPING = """
        {
            "_data_stream_timestamp": {
                "enabled": true
            },
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "gauge": {
                    "type": "long"
                }
            }
        }
        """;

    private static final String MULTI_METRIC_MAPPING = """
        {
            "_data_stream_timestamp": {
                "enabled": true
            },
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "counter": {
                    "type": "long"
                },
                "gauge": {
                    "type": "long"
                }
            }
        }
        """;

    private static final String OTEL_COUNTER_LONG_MAPPING = """
        {
            "_data_stream_timestamp": {
                "enabled": true
            },
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "field": {
                    "type": "keyword",
                    "time_series_dimension": true
                },
                "packets": {
                    "type": "long",
                    "time_series_metric": "counter"
                },
                "temperature": {
                    "type": "long",
                    "time_series_metric": "gauge"
                }
            }
        }
        """;

    private static final String LOGS_MAPPING = """
        {
            "_data_stream_timestamp": {
                "enabled": true
            },
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "hostname": {
                    "type": "keyword"
                },
                "response_size": {
                    "type": "long"
                },
                "message": {
                    "type": "text"
                }
            }
        }
        """;

    private static final String COLUMNAR_IP_MAPPING = """
        {
            "properties": {
                "ip": {
                    "type": "ip"
                },
                "ip_single": {
                    "type": "ip",
                    "multi_value": false
                },
                "ip_points": {
                    "type": "ip",
                    "index": true
                },
                "ip_keyword": {
                    "type": "keyword"
                }
            }
        }
        """;

    private static final String COLUMNAR_MAPPING = """
        {
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "category": {
                    "type": "keyword"
                },
                "size": {
                    "type": "long"
                },
                "score": {
                    "type": "double"
                },
                "body": {
                    "type": "text"
                },
                "payload": {
                    "type": "binary"
                }
            }
        }
        """;

    public void testUseBloomFilter() throws IOException {
        final boolean timeSeries = randomBoolean();
        final boolean randomSyntheticId = syntheticId(timeSeries);
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(false, timeSeries, false, randomSyntheticId);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(true));
        assertThat(
            perFieldMapperCodec.getPostingsFormatForField("_id"),
            instanceOf(randomSyntheticId ? TSDBSyntheticIdPostingsFormat.class : ES87BloomFilterPostingsFormat.class)
        );
        assertThat(perFieldMapperCodec.useBloomFilter("another_field"), is(false));

        Class<? extends PostingsFormat> expectedPostingsFormat = timeSeries ? ES812PostingsFormat.class : Lucene104PostingsFormat.class;
        assertThat(perFieldMapperCodec.getPostingsFormatForField("another_field"), instanceOf(expectedPostingsFormat));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled() throws IOException {
        final boolean randomSyntheticId = syntheticId(true);
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, true, false, randomSyntheticId);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(true));
        assertThat(
            perFieldMapperCodec.getPostingsFormatForField("_id"),
            instanceOf(randomSyntheticId ? TSDBSyntheticIdPostingsFormat.class : ES87BloomFilterPostingsFormat.class)
        );
        assertThat(perFieldMapperCodec.useBloomFilter("another_field"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("another_field"), instanceOf(ES812PostingsFormat.class));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_noTimeSeriesMode() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, false, false, false);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(Lucene104PostingsFormat.class));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_noTimeSeriesMode_dataStreamTimestampSettingEnabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
            true,
            false,
            false,
            false,
            dataStreamTimestampBloomFilterNodeSettings()
        );
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(true));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(ES87BloomFilterPostingsFormat.class));
        assertThat(perFieldMapperCodec.useBloomFilter("another_field"), is(false));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_noTimeSeriesMode_dataStreamTimestampSettingEnabled_disableBloomFilter()
        throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
            true,
            false,
            true,
            false,
            dataStreamTimestampBloomFilterNodeSettings()
        );
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(Lucene104PostingsFormat.class));
        assertWarnings(
            "[index.bloom_filter_for_id_field.enabled] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the deprecation documentation for the next major version."
        );
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_noTimeSeriesMode_idBloomFilterEnabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplierWithIdBloomFilter(true, true, false, Settings.EMPTY);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(true));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(ES87BloomFilterPostingsFormat.class));
        assertThat(perFieldMapperCodec.useBloomFilter("another_field"), is(false));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_noTimeSeriesMode_idBloomFilterOverridesNodeSetting() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplierWithIdBloomFilter(
            true,
            false,
            false,
            dataStreamTimestampBloomFilterNodeSettings()
        );
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(Lucene104PostingsFormat.class));
    }

    public void testUseBloomFilter_idBloomFilterDisabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplierWithIdBloomFilter(false, false, false, Settings.EMPTY);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(Lucene104PostingsFormat.class));
    }

    public void testUseBloomFilter_idBloomFilterEnabled_disableBloomFilter() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplierWithIdBloomFilter(randomBoolean(), true, true, Settings.EMPTY);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(Lucene104PostingsFormat.class));
        assertWarnings(
            "[index.bloom_filter_for_id_field.enabled] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the deprecation documentation for the next major version."
        );
    }

    public void testUseBloomFilterLogsdbWithTimestampFieldEnabled_dataStreamTimestampSettingEnabled() throws IOException {
        Settings indexSettings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB).build();
        MapperService mapperService = MapperTestUtils.newMapperService(
            xContentRegistry(),
            createTempDir(),
            indexSettings,
            dataStreamTimestampBloomFilterNodeSettings(),
            "test"
        );
        mapperService.merge("type", new CompressedXContent(LOGS_MAPPING), MapperService.MergeReason.MAPPING_UPDATE);
        PerFieldFormatSupplier perFieldMapperCodec = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(true));
        assertThat(perFieldMapperCodec.getPostingsFormatForField("_id"), instanceOf(ES87BloomFilterPostingsFormat.class));
        assertThat(perFieldMapperCodec.useBloomFilter("hostname"), is(false));
    }

    public void testUseBloomFilterWithTimestampFieldEnabled_disableBloomFilter() throws IOException {
        final boolean randomSyntheticId = syntheticId(true);
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, true, true, randomSyntheticId);
        assertThat(perFieldMapperCodec.useBloomFilter("_id"), is(false));
        assertThat(
            perFieldMapperCodec.getPostingsFormatForField("_id"),
            instanceOf(randomSyntheticId ? TSDBSyntheticIdPostingsFormat.class : ES812PostingsFormat.class)
        );
        assertWarnings(
            "[index.bloom_filter_for_id_field.enabled] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the deprecation documentation for the next major version."
        );
    }

    public void testUseEs812PostingsFormat() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec;

        // standard index mode
        perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.STANDARD, METRIC_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("gauge"), instanceOf(Lucene104PostingsFormat.class));

        perFieldMapperCodec = createFormatSupplier(false, true, IndexMode.STANDARD, METRIC_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("gauge"), instanceOf(ES812PostingsFormat.class));

        // LogsDB index mode
        // by default, logsdb uses the ES 8.12 postings format
        perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.LOGSDB, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));

        perFieldMapperCodec = createFormatSupplier(false, true, IndexMode.LOGSDB, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));

        // time series index mode
        // by default, time_series uses the ES 8.12 postings format
        perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.TIME_SERIES, METRIC_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("gauge"), instanceOf(ES812PostingsFormat.class));

        perFieldMapperCodec = createFormatSupplier(false, true, IndexMode.TIME_SERIES, METRIC_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("gauge"), instanceOf(ES812PostingsFormat.class));

        // Columnar index mode
        // by default, columnar uses the ES 8.12 postings format
        perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.COLUMNAR, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));

        perFieldMapperCodec = createFormatSupplier(false, true, IndexMode.COLUMNAR, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));

        // Columnar LogsDB index mode
        // by default, logsdb_columnar uses the ES 8.12 postings format
        perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.LOGSDB_COLUMNAR, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));

        perFieldMapperCodec = createFormatSupplier(false, true, IndexMode.LOGSDB_COLUMNAR, LOGS_MAPPING);
        assertThat(perFieldMapperCodec.getPostingsFormatForField("message"), instanceOf(ES812PostingsFormat.class));
    }

    public void testUseEs812PostingsFormatForIdFieldBeforeLucene105() throws IOException {
        int numIterations = randomIntBetween(2, 64);
        for (int i = 0; i < numIterations; i++) {
            var indexMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB, IndexMode.TIME_SERIES);
            String mapping = randomFrom(METRIC_MAPPING, MULTI_METRIC_MAPPING, LOGS_MAPPING);
            IndexVersion indexVersion = IndexVersionUtils.randomVersionBetween(
                IndexVersions.ID_FIELD_USE_ES812_POSTINGS_FORMAT,
                IndexVersionUtils.getPreviousVersion(IndexVersions.ID_FIELD_USE_DEFAULT_POSTINGS_FORMAT)
            );
            final boolean randomSyntheticId = syntheticId(indexMode.equals(IndexMode.TIME_SERIES))
                && indexVersion.onOrAfter(IndexVersions.TIME_SERIES_USE_SYNTHETIC_ID_94);
            PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
                null,
                randomBoolean(),
                randomBoolean(),
                indexVersion,
                indexMode,
                mapping,
                randomSyntheticId
            );
            var result = perFieldMapperCodec.getPostingsFormatForField("_id");
            if (result instanceof ES87BloomFilterPostingsFormat es87BloomFilterPostingsFormat) {
                Function<String, PostingsFormat> postingsFormats = es87BloomFilterPostingsFormat.getPostingsFormats();
                result = postingsFormats.apply("_id");
            }
            assertThat(result, (instanceOf(randomSyntheticId ? TSDBSyntheticIdPostingsFormat.class : ES812PostingsFormat.class)));
        }
    }

    /**
     * 9_111_0_xx index versions were backported to 9.5 without the default _id postings format change, so on stateful they still use
     * the ES812 postings format, while stateless uses the default from the original gate.
     */
    public void testIdFieldPostingsFormatForBackportedVersionsDependsOnStateless() throws IOException {
        Settings statelessNode = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        // one temp dir for all the mapper services: a class temp dir only has a limited number of names, and this test runs many times
        // under the flakiness job
        Path home = createTempDir();
        for (IndexVersion backported : List.of(
            IndexVersions.UPGRADE_TO_LUCENE_10_5_1,
            IndexVersions.UPGRADE_TO_LUCENE_10_5_2_BACKPORT_9_5
        )) {
            assertThat(idPostingsFormat(home, backported, Settings.EMPTY), instanceOf(ES812PostingsFormat.class));
        }
        assertThat(
            idPostingsFormat(home, IndexVersions.ID_FIELD_USE_DEFAULT_POSTINGS_FORMAT, statelessNode),
            instanceOf(Lucene104PostingsFormat.class)
        );
        assertThat(
            idPostingsFormat(home, IndexVersionUtils.getPreviousVersion(IndexVersions.ID_FIELD_USE_DEFAULT_POSTINGS_FORMAT), statelessNode),
            instanceOf(ES812PostingsFormat.class)
        );
        assertThat(
            idPostingsFormat(home, IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG, Settings.EMPTY),
            instanceOf(Lucene104PostingsFormat.class)
        );
    }

    private PostingsFormat idPostingsFormat(Path home, IndexVersion indexVersion, Settings nodeSettings) throws IOException {
        Settings indexSettings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.STANDARD)
            .put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion)
            .build();
        MapperService mapperService = MapperTestUtils.newMapperService(
            xContentRegistry(),
            home,
            indexSettings,
            nodeSettings,
            new IndicesModule(List.of()),
            "test",
            new Setting<?>[0]
        );
        mapperService.merge("type", new CompressedXContent(METRIC_MAPPING), MapperService.MergeReason.MAPPING_UPDATE);
        PostingsFormat result = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null).getPostingsFormatForField(
            "_id"
        );
        if (result instanceof ES87BloomFilterPostingsFormat bloomFilterPostingsFormat) {
            result = bloomFilterPostingsFormat.getPostingsFormats().apply("_id");
        }
        return result;
    }

    public void testUseDefaultPostingsFormatForIdFieldAfterLucene105() throws IOException {
        String mapping = randomFrom(METRIC_MAPPING, MULTI_METRIC_MAPPING, LOGS_MAPPING);
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
            null,
            randomBoolean(),
            false,
            IndexVersion.current(),
            IndexMode.STANDARD,
            mapping,
            false
        );
        var result = perFieldMapperCodec.getPostingsFormatForField("_id");
        assertThat(result, (instanceOf(Lucene104PostingsFormat.class)));
    }

    public void testUseES87TSDBEncodingForTimestampField() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, true, true, syntheticId(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
    }

    public void testDoNotUseES87TSDBEncodingForTimestampFieldNonTimeSeriesIndex() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, false, true, false);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(false));
    }

    public void testEnableES87TSDBCodec() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, false, IndexMode.TIME_SERIES, METRIC_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
    }

    public void testDisableES87TSDBCodec() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.TIME_SERIES, METRIC_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(false));
    }

    private static Settings dataStreamTimestampBloomFilterNodeSettings() {
        return Settings.builder().put(IndexSettings.BLOOM_FILTER_ID_FIELD_WITH_DATA_STREAM_TIMESTAMP_ENABLED_SETTING_NAME, true).build();
    }

    private PerFieldFormatSupplier createFormatSupplier(
        boolean timestampField,
        boolean timeSeries,
        boolean disableBloomFilter,
        boolean syntheticId
    ) throws IOException {
        return createFormatSupplier(timestampField, timeSeries, disableBloomFilter, syntheticId, Settings.EMPTY);
    }

    private PerFieldFormatSupplier createFormatSupplier(
        boolean timestampField,
        boolean timeSeries,
        boolean disableBloomFilter,
        boolean syntheticId,
        Settings nodeSettings
    ) throws IOException {
        Settings.Builder settings = Settings.builder();
        if (timeSeries) {
            settings.put(IndexSettings.MODE.getKey(), "time_series");
            settings.put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field");
            settings.put(IndexSettings.SYNTHETIC_ID.getKey(), syntheticId);
        }
        if (disableBloomFilter) {
            settings.put(IndexSettings.BLOOM_FILTER_ID_FIELD_ENABLED_SETTING.getKey(), false);
        }
        MapperService mapperService = MapperTestUtils.newMapperService(
            xContentRegistry(),
            createTempDir(),
            settings.build(),
            nodeSettings,
            "test"
        );
        if (timestampField) {
            String mapping = """
                {
                    "_data_stream_timestamp": {
                        "enabled": true
                    },
                    "properties": {
                        "@timestamp": {
                            "type": "date"
                        }
                    }
                }
                """;
            mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        }
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    private PerFieldFormatSupplier createFormatSupplierWithIdBloomFilter(
        boolean timestampField,
        boolean idBloomFilter,
        boolean disableBloomFilter,
        Settings nodeSettings
    ) throws IOException {
        Settings.Builder settings = Settings.builder();
        if (disableBloomFilter) {
            settings.put(IndexSettings.BLOOM_FILTER_ID_FIELD_ENABLED_SETTING.getKey(), false);
        }
        MapperService mapperService = MapperTestUtils.newMapperService(
            xContentRegistry(),
            createTempDir(),
            settings.build(),
            nodeSettings,
            "test"
        );
        String mapping = Strings.format("""
            {
                "_id": {
                    "bloom_filter": %s
                },
                "_data_stream_timestamp": {
                    "enabled": %s
                },
                "properties": {
                    "@timestamp": {
                        "type": "date"
                    }
                }
            }
            """, idBloomFilter, timestampField);
        mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    public void testUseES87TSDBEncodingSettingDisabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(false, false, IndexMode.TIME_SERIES, MULTI_METRIC_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("counter")), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(false));
    }

    public void testUseTimeSeriesModeDisabledCodecDisabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.STANDARD, MULTI_METRIC_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("counter")), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(false));
    }

    public void testUseTimeSeriesDocValuesCodecSetting() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
            true,
            null,
            false,
            null,
            IndexMode.STANDARD,
            MULTI_METRIC_MAPPING,
            false
        );
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("counter")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(true));
    }

    public void testUseTimeSeriesModeAndCodecEnabled() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(true, false, IndexMode.TIME_SERIES, MULTI_METRIC_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("counter")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("gauge")), is(true));
    }

    public void testLogsIndexMode() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.LOGSDB, LOGS_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("hostname")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("response_size")), is(true));
    }

    public void testColumnarIndexMode() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.COLUMNAR, LOGS_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("hostname")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("response_size")), is(true));
    }

    public void testColumnarLogsdbIndexMode() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.LOGSDB_COLUMNAR, LOGS_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("@timestamp")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("hostname")), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat("response_size")), is(true));
    }

    public void testMetaFields() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.LOGSDB, LOGS_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(TimeSeriesIdFieldMapper.NAME)), is(true));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(TimeSeriesRoutingHashFieldMapper.NAME)), is(true));
        // See: PerFieldFormatSupplier why these fields shouldn't use tsdb codec
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(SourceFieldMapper.RECOVERY_SOURCE_NAME)), is(false));
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME)), is(false));
    }

    public void testSeqnoField() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(IndexMode.LOGSDB, LOGS_MAPPING);
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(SeqNoFieldMapper.NAME)), is(true));
    }

    public void testIdField() throws IOException {
        PerFieldFormatSupplier perFieldMapperCodec = createFormatSupplier(
            randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.LOGSDB),
            LOGS_MAPPING
        );
        assertThat((perFieldMapperCodec.useTSDBDocValuesFormat(IdFieldMapper.NAME)), is(true));
    }

    private PerFieldFormatSupplier createFormatSupplier(IndexMode mode, String mapping) throws IOException {
        return createFormatSupplier(null, false, mode, mapping);
    }

    private PerFieldFormatSupplier createFormatSupplier(
        Boolean enableES87TSDBCodec,
        Boolean useEs812PostingsFormat,
        IndexMode mode,
        String mapping
    ) throws IOException {
        return createFormatSupplier(null, enableES87TSDBCodec, useEs812PostingsFormat, null, mode, mapping, null);
    }

    private PerFieldFormatSupplier createFormatSupplier(
        Boolean enableES87TSDBCodec,
        Boolean useEs812PostingsFormat,
        IndexMode mode,
        String mapping,
        boolean syntheticId
    ) throws IOException {
        return createFormatSupplier(null, enableES87TSDBCodec, useEs812PostingsFormat, null, mode, mapping, syntheticId);
    }

    private PerFieldFormatSupplier createFormatSupplier(
        Boolean useTimeSeriesDocValuesFormatSetting,
        Boolean enableES87TSDBCodec,
        Boolean useEs812PostingsFormat,
        IndexVersion indexVersion,
        IndexMode mode,
        String mapping,
        Boolean syntheticId
    ) throws IOException {
        Settings.Builder settings = Settings.builder();
        settings.put(IndexSettings.MODE.getKey(), mode);
        if (mode == IndexMode.TIME_SERIES) {
            settings.put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field");
        }
        if (syntheticId != null) {
            settings.put(IndexSettings.SYNTHETIC_ID.getKey(), syntheticId);
        }
        if (enableES87TSDBCodec != null) {
            settings.put(IndexSettings.TIME_SERIES_ES87TSDB_CODEC_ENABLED_SETTING.getKey(), enableES87TSDBCodec);
        }
        if (useTimeSeriesDocValuesFormatSetting != null) {
            settings.put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), useTimeSeriesDocValuesFormatSetting);
        }
        if (useEs812PostingsFormat) {
            settings.put(IndexSettings.USE_ES_812_POSTINGS_FORMAT.getKey(), true);
        }
        if (indexVersion != null) {
            settings.put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion);
        }
        MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings.build(), "test");
        mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    private static final List<IndexMode> INDEX_MODES_UNDER_TEST = List.of(IndexMode.TIME_SERIES, IndexMode.STANDARD, IndexMode.LOGSDB);

    private static String mappingFor(final IndexMode mode) {
        return mode == IndexMode.LOGSDB ? LOGS_MAPPING : METRIC_MAPPING;
    }

    private static String fieldFor(final IndexMode mode) {
        return mode == IndexMode.LOGSDB ? "hostname" : "gauge";
    }

    public void testES95OnlyUsedForTimeSeriesWhenSettingEnabled() throws IOException {
        for (IndexMode mode : INDEX_MODES_UNDER_TEST) {
            final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(mode, mappingFor(mode), IndexVersion.current());
            final DocValuesFormat format = supplier.getDocValuesFormatForField(fieldFor(mode));
            if (mode == IndexMode.TIME_SERIES) {
                assertThat("mode=" + mode, format, instanceOf(ES95TSDBDocValuesFormat.class));
            } else {
                assertFalse("mode=" + mode + " expected non-ES95", format instanceof ES95TSDBDocValuesFormat);
            }
        }
    }

    public void testES95DocValuesFormatUsedForTimestampField() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
            IndexMode.TIME_SERIES,
            METRIC_MAPPING,
            IndexVersion.current()
        );
        final DocValuesFormat format = supplier.getDocValuesFormatForField("@timestamp");
        assertThat(format, instanceOf(ES95TSDBDocValuesFormat.class));
    }

    public void testES819UsedAcrossModesWhenSettingDisabled() throws IOException {
        for (IndexMode mode : INDEX_MODES_UNDER_TEST) {
            final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
                mode,
                mappingFor(mode),
                IndexVersion.current(),
                false,
                true
            );
            final DocValuesFormat format = supplier.getDocValuesFormatForField(fieldFor(mode));
            assertFalse("mode=" + mode + " expected non-ES95", format instanceof ES95TSDBDocValuesFormat);
        }
    }

    public void testES819UsedAcrossModesWithOldIndexVersion() throws IOException {
        final IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.ES95_TSDB_CODEC_FEATURE_FLAG);
        for (IndexMode mode : INDEX_MODES_UNDER_TEST) {
            final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(mode, mappingFor(mode), oldVersion);
            assertThat("mode=" + mode, supplier.useTSDBDocValuesFormat(fieldFor(mode)), is(true));
            final DocValuesFormat format = supplier.getDocValuesFormatForField(fieldFor(mode));
            assertFalse("mode=" + mode + " expected non-ES95", format instanceof ES95TSDBDocValuesFormat);
        }
    }

    public void testES95NotUsedForStandardWithDefaultDocValuesFormat() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
            IndexMode.STANDARD,
            METRIC_MAPPING,
            IndexVersion.current(),
            true,
            false
        );
        final DocValuesFormat format = supplier.getDocValuesFormatForField("gauge");
        assertFalse("Expected non-ES95 format", format instanceof ES95TSDBDocValuesFormat);
    }

    public void testColumnarUsedForKeywordInColumnarMode() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(mode, randomColumnarEligibleIndexVersion());
            assertThat("mode=" + mode, supplier.getDocValuesFormatForField("category"), instanceOf(ColumNARDocValuesFormat.class));
        }
    }

    public void testColumnarNotUsedForNonKeywordField() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), randomColumnarEligibleIndexVersion());
        assertFalse(
            "long companion field must not be routed to ColumNAR",
            supplier.getDocValuesFormatForField("size") instanceof ColumNARDocValuesFormat
        );
        assertFalse(
            "double companion field must not be routed to ColumNAR",
            supplier.getDocValuesFormatForField("score") instanceof ColumNARDocValuesFormat
        );
    }

    public void testColumnarNotUsedInNonColumnarMode() throws IOException {
        final IndexMode nonColumnarMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(nonColumnarMode, randomColumnarEligibleIndexVersion());
        assertFalse("mode=" + nonColumnarMode, supplier.getDocValuesFormatForField("category") instanceof ColumNARDocValuesFormat);
    }

    public void testColumnarNotUsedForOldIndexVersion() throws IOException {
        final IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG);
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), oldVersion);
        assertFalse(supplier.getDocValuesFormatForField("category") instanceof ColumNARDocValuesFormat);
    }

    private static final StringColumnOptions ID_OPTIONS = StringColumnOptions.DEFAULT.withPolicies(
        DictionaryPolicy.NONE,
        SummaryPolicy.NONE
    ).withSingleValued(true).withChunkRanges(false);

    public void testColumnarUsedForIdInColumnarMode() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR)) {
            final IndexVersion version = IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_ID_FIELD, IndexVersion.current());
            final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(mode, version);
            assertThat("mode=" + mode, supplier.getDocValuesFormatForField("_id"), instanceOf(ColumNARDocValuesFormat.class));
            assertEquals(ID_OPTIONS, supplier.columnarFields().stringOptionsOf("_id"));
        }
    }

    public void testColumnarNotUsedForIdBeforeColumnarIdFieldVersion() throws IOException {
        final IndexVersion oldVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_ID_FIELD)
        );
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), oldVersion);
        assertFalse(supplier.getDocValuesFormatForField("_id") instanceof ColumNARDocValuesFormat);
    }

    public void testColumnarNotUsedForIdInNonColumnarMode() throws IOException {
        final IndexMode nonColumnarMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(nonColumnarMode, IndexVersion.current());
        assertFalse(supplier.getDocValuesFormatForField("_id") instanceof ColumNARDocValuesFormat);
    }

    public void testSliceIdColumnarStringOptions() {
        assertEquals(ID_OPTIONS, SliceIdFieldMapper.COLUMNAR.columnarStringOptions());
        assertNull(SliceIdFieldMapper.DOCUMENT.columnarStringOptions());
    }

    public void testColumnarUsedForIpInColumnarMode() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            final IndexVersion version = IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_IP_FIELD, IndexVersion.current());
            final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(mode, version, COLUMNAR_IP_MAPPING);
            assertThat("mode=" + mode, supplier.getDocValuesFormatForField("ip"), instanceOf(ColumNARDocValuesFormat.class));
            assertThat("mode=" + mode, supplier.getDocValuesFormatForField("ip_single"), instanceOf(ColumNARDocValuesFormat.class));
            assertEquals(StringColumnOptions.DEFAULT, supplier.columnarFields().stringOptionsOf("ip"));
            assertEquals(StringColumnOptions.DEFAULT.withSingleValued(true), supplier.columnarFields().stringOptionsOf("ip_single"));
        }
    }

    public void testColumnarUsedForIpWithPoints() throws IOException {
        final IndexVersion version = IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_IP_FIELD, IndexVersion.current());
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), version, COLUMNAR_IP_MAPPING);
        assertThat(supplier.getDocValuesFormatForField("ip_points"), instanceOf(ColumNARDocValuesFormat.class));
        assertEquals(StringColumnOptions.DEFAULT, supplier.columnarFields().stringOptionsOf("ip_points"));
    }

    public void testColumnarNotUsedForIpBeforeColumnarIpFieldVersion() throws IOException {
        final IndexVersion oldVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IP_FIELD)
        );
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), oldVersion, COLUMNAR_IP_MAPPING);
        assertFalse(supplier.getDocValuesFormatForField("ip") instanceof ColumNARDocValuesFormat);
        assertFalse(supplier.getDocValuesFormatForField("ip_single") instanceof ColumNARDocValuesFormat);
        assertThat(supplier.getDocValuesFormatForField("ip_keyword"), instanceOf(ColumNARDocValuesFormat.class));
    }

    public void testColumnarNotUsedForIpInNonColumnarMode() throws IOException {
        final IndexMode nonColumnarMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final String mapping = """
            {"properties": {"ip": {"type": "ip"}}}
            """;
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(nonColumnarMode, IndexVersion.current(), mapping);
        assertFalse("mode=" + nonColumnarMode, supplier.getDocValuesFormatForField("ip") instanceof ColumNARDocValuesFormat);
    }

    public void testColumnarUsedForTextInColumnarMode() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(mode, randomColumnarEligibleIndexVersion());
            assertThat("mode=" + mode, supplier.getDocValuesFormatForField("body"), instanceOf(ColumNARDocValuesFormat.class));
        }
    }

    public void testColumnarNotUsedForTextInNonColumnarMode() throws IOException {
        final IndexMode nonColumnarMode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(nonColumnarMode, randomColumnarEligibleIndexVersion());
        assertFalse("mode=" + nonColumnarMode, supplier.getDocValuesFormatForField("body") instanceof ColumNARDocValuesFormat);
    }

    public void testColumnarNotUsedForTextOnOldIndexVersion() throws IOException {
        final IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG);
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), oldVersion);
        assertFalse(supplier.getDocValuesFormatForField("body") instanceof ColumNARDocValuesFormat);
    }

    /** A text column is written without a dictionary; a keyword column with one. */
    public void testTextAsksForNoDictionary() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), randomColumnarEligibleIndexVersion());
        final StringColumnOptions text = supplier.columnarFields().stringOptionsOf("body");
        assertNotNull("a columnar text field is written as a string column", text);
        assertEquals("surveying a text column for a dictionary is not worth it", DictionaryPolicy.NONE, text.dictionary());
        assertEquals(
            "a keyword column is still worth a dictionary",
            StringColumnOptions.DEFAULT_DICTIONARY,
            supplier.columnarFields().stringOptionsOf("category").dictionary()
        );
    }

    /** The field says how its string column is written, and a field that is not one says nothing. */
    public void testColumnarStringOptionsComeFromTheField() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), randomColumnarEligibleIndexVersion());
        final StringColumnOptions options = supplier.columnarFields().stringOptionsOf("category");
        assertNotNull("a columnar keyword field is written as a string column", options);
        assertEquals("a keyword column is worth a dictionary", StringColumnOptions.DEFAULT_DICTIONARY, options.dictionary());
        assertNull("a long field is not a string column", supplier.columnarFields().stringOptionsOf("size"));
        assertNull("a double field is not a string column", supplier.columnarFields().stringOptionsOf("score"));
    }

    public void testFieldsOutsideTheIndexSortKeepNoChunkBounds() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR)) {
            final PerFieldFormatSupplier fields = createColumnarFormatSupplier(mode, IndexVersion.current());
            for (String field : List.of("category", "body", IdFieldMapper.NAME)) {
                final StringColumnOptions options = fields.columnarFields().stringOptionsOf(field);
                assertNotNull(mode + " " + field, options);
                assertFalse(mode + " " + field, options.chunkRangesEnabled());
            }
            final StringColumnOptions payload = fields.columnarFields().stringOptionsOf("payload");
            assertTrue(mode + " payload", payload == null || payload.chunkRangesEnabled() == false);
        }
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            final PerFieldFormatSupplier fields = createColumnarFormatSupplier(mode, IndexVersion.current(), COLUMNAR_IP_MAPPING);
            for (String field : List.of("ip", "ip_single", "ip_keyword")) {
                final StringColumnOptions options = fields.columnarFields().stringOptionsOf(field);
                assertNotNull(mode + " " + field, options);
                assertFalse(mode + " " + field, options.chunkRangesEnabled());
            }
        }
    }

    /** A field the codec does not store is not written as a string column, whatever its type. */
    public void testColumnarStringOptionsAbsentWhenTheCodecIsOff() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(
            randomColumnarMode(),
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG)
        );
        assertNull(supplier.columnarFields().stringOptionsOf("category"));
    }

    /**
     * A vectordb index never scans {@code _id} -- the only read of it is the top-N fetch -- so it is written
     * with its own format instance, cutting a block at 128 documents rather than the thousands the scanned
     * columns around it are written in.
     */
    public void testVectorDbColumnarIdDocValuesFormat() throws IOException {
        final IndexVersion beforeColumnarId = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_ID_FIELD)
        );
        final PerFieldFormatSupplier oldSupplier = createColumnarFormatSupplier(IndexMode.VECTORDB_COLUMNAR, beforeColumnarId);
        final DocValuesFormat oldIdFormat = oldSupplier.getDocValuesFormatForField(IdFieldMapper.NAME);
        final DocValuesFormat oldOtherFormat = oldSupplier.getDocValuesFormatForField("size");

        assertNotSame("_id is written by its own instance", oldIdFormat, oldOtherFormat);
        assertThat("but by the same format, so one reader serves both", oldIdFormat.getName(), equalTo(oldOtherFormat.getName()));
        assertThat(((ES819TSDBDocValuesFormat) oldIdFormat).binaryBlockCountThreshold(), equalTo(128));
        assertThat(((ES819TSDBDocValuesFormat) oldOtherFormat).binaryBlockCountThreshold(), equalTo(8096));
    }

    public void testVectorDbColumnarIdUsesSmallChunks() throws IOException {
        final IndexVersion version = IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_ID_FIELD, IndexVersion.current());
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(IndexMode.VECTORDB_COLUMNAR, version);
        assertThat(supplier.getDocValuesFormatForField(IdFieldMapper.NAME), instanceOf(ColumNARDocValuesFormat.class));
        final StringColumnOptions options = supplier.columnarFields().stringOptions(IdFieldMapper.NAME, ColumnarFieldType.STRING);
        assertEquals(DictionaryPolicy.NONE, options.dictionary());
        assertThat(options.sizes().plainChunks(), equalTo(new ChunkBounds(32 * 1024, 128)));
        assertThat(options.sizes().escapeChunks(), equalTo(new ChunkBounds(32 * 1024, 128)));
    }

    /**
     * A vectordb index reads its keyword and text columns a few documents at a time, so their chunks are cut at
     * one block of values and 32KB rather than the thousands a scanned column is written in. Each field keeps its own
     * policies: text still has no dictionary, keyword still has one.
     */
    public void testVectorDbColumnarStringColumnsUseSmallChunks() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(
            IndexMode.VECTORDB_COLUMNAR,
            randomColumnarEligibleIndexVersion()
        );
        for (String field : List.of("category", "body")) {
            assertThat(field, supplier.getDocValuesFormatForField(field), instanceOf(ColumNARDocValuesFormat.class));
            final StringColumnOptions.Sizes sizes = supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING).sizes();
            assertThat(field, sizes.plainChunks(), equalTo(new ChunkBounds(32 * 1024, 128)));
            assertThat(field, sizes.escapeChunks(), equalTo(new ChunkBounds(32 * 1024, 128)));
            assertThat(field, sizes.compressedOrdinalBlockSize(), equalTo(512));
            assertThat(field, sizes.valuesPerBlock(), equalTo(StringColumnOptions.DEFAULT_VALUES_PER_BLOCK));
        }
        assertEquals(DictionaryPolicy.NONE, supplier.columnarFields().stringOptions("body", ColumnarFieldType.STRING).dictionary());
        assertEquals(
            StringColumnOptions.DEFAULT_DICTIONARY,
            supplier.columnarFields().stringOptions("category", ColumnarFieldType.STRING).dictionary()
        );
        final StringColumnOptions.Sizes payload = supplier.columnarFields().stringOptions("payload", ColumnarFieldType.STRING).sizes();
        assertThat("a payload column is never given larger chunks", payload.plainChunks(), equalTo(new ChunkBounds(32 * 1024, 128)));
    }

    public void testStringColumnOptionsKeepEachFieldsFramingInEveryColumnarMode() throws IOException {
        final List<IndexMode> modes = List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR);
        final String mapping = """
            {
                "properties": {
                    "category": { "type": "keyword" },
                    "host": { "type": "keyword", "multi_value": false },
                    "body": { "type": "text" }
                }
            }
            """;
        for (IndexMode mode : modes) {
            final Settings settings = Settings.builder()
                .put(IndexSettings.MODE.getKey(), mode)
                .put(IndexMetadata.SETTING_VERSION_CREATED, randomColumnarEligibleIndexVersion())
                .build();
            final MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings, "test");
            mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
            final PerFieldFormatSupplier supplier = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
            for (String field : List.of("category", "host", "body")) {
                assertThat(
                    "mode=" + mode + " " + field,
                    supplier.getDocValuesFormatForField(field),
                    instanceOf(ColumNARDocValuesFormat.class)
                );
            }
            assertFalse("mode=" + mode, supplier.columnarFields().stringOptions("category", ColumnarFieldType.STRING).singleValued());
            assertTrue("mode=" + mode, supplier.columnarFields().stringOptions("host", ColumnarFieldType.STRING).singleValued());
            assertFalse("mode=" + mode, supplier.columnarFields().stringOptions("body", ColumnarFieldType.STRING).singleValued());
        }
    }

    public void testOnlyThePrimaryIndexSortFieldBoundsItsPlainColumn() throws IOException {
        final String mapping = """
            {
                "properties": {
                    "host": { "type": "keyword" },
                    "category": { "type": "keyword" },
                    "region": { "type": "keyword" },
                    "body": { "type": "text" }
                }
            }
            """;
        for (boolean sorted : new boolean[] { true, false }) {
            final Settings.Builder settings = Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR)
                .put(IndexMetadata.SETTING_VERSION_CREATED, randomColumnarEligibleIndexVersion());
            if (sorted) {
                settings.putList(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host", "category");
            }
            final MapperService mapperService = MapperTestUtils.newMapperService(
                xContentRegistry(),
                createTempDir(),
                settings.build(),
                "test"
            );
            mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
            final PerFieldFormatSupplier supplier = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
            assertEquals(sorted, supplier.columnarFields().stringOptions("host", ColumnarFieldType.STRING).enablePlainSkipIndex());
            for (String field : List.of("category", "region", "body")) {
                assertFalse(field, supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING).enablePlainSkipIndex());
            }
            for (String field : List.of("host", "category", "region")) {
                final StringColumnOptions options = supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING);
                assertEquals(field, StringColumnOptions.DEFAULT_DICTIONARY, options.dictionary());
                assertTrue(field, options.enableSkipIndex());
            }
        }
    }

    public void testBloomFiltersAreWrittenOnlyForKeywordAndIpFieldsWithoutAnIndex() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final String mapping = """
            {
                "properties": {
                    "host": { "type": "keyword" },
                    "category": { "type": "keyword" },
                    "address": { "type": "ip", "index": false },
                    "indexed": { "type": "keyword", "index": true },
                    "body": { "type": "text" }
                }
            }
            """;
        final IndexVersion filterVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_MEMBERSHIP_FILTER,
            IndexVersion.current()
        );
        final IndexVersion olderVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_IP_FIELD,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)
        );
        for (IndexVersion version : List.of(filterVersion, olderVersion)) {
            final int expected = version == filterVersion ? 10 : 0;
            final Settings.Builder settings = Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR)
                .put(IndexMetadata.SETTING_VERSION_CREATED, version)
                .putList(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "host");
            final MapperService mapperService = MapperTestUtils.newMapperService(
                xContentRegistry(),
                createTempDir(),
                settings.build(),
                "test"
            );
            mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
            final PerFieldFormatSupplier supplier = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
            // The primary sort field is in order, which its bounds already serve.
            final StringColumnOptions primary = supplier.columnarFields().stringOptions("host", ColumnarFieldType.STRING);
            assertEquals(0, primary.membershipBitsPerValue());
            assertTrue(primary.enablePlainSkipIndex());
            for (String field : List.of("category", "address")) {
                final StringColumnOptions options = supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING);
                assertEquals(field + " on " + version, expected, options.membershipBitsPerValue());
                assertFalse(options.enablePlainSkipIndex());
            }
            // A field with an index answers its term queries already.
            for (String field : List.of("indexed", "body")) {
                assertEquals(field, 0, supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING).membershipBitsPerValue());
            }
        }
    }

    public void testStringColumnOptionsAreNotGuessedForAFieldWithoutThem() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarFormatSupplier(randomColumnarMode(), randomColumnarEligibleIndexVersion());
        for (String field : List.of("unmapped", "size")) {
            final IllegalStateException e = expectThrows(
                IllegalStateException.class,
                () -> supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING)
            );
            assertThat(e.getMessage(), containsString("field [" + field + "]"));
        }
    }

    private static final String COLUMNAR_NUMERIC_MAPPING = """
        {
            "properties": {
                "@timestamp": { "type": "date" },
                "size": { "type": "long" },
                "requests": { "type": "long", "time_series_metric": "counter" },
                "sorted": { "type": "long" },
                "terms": { "type": "long", "index": true, "index_terms": true },
                "count": { "type": "integer" },
                "score": { "type": "double" },
                "category": { "type": "keyword" }
            }
        }
        """;

    /**
     * With the setting on, {@code long} fields go to ColumNAR as numeric columns; the rest stay where they were. Without the
     * feature flag the setting is ignored, and no numeric field goes to ColumNAR.
     */
    public void testColumnarNumericCodecRoutesLongFields() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarNumericFormatSupplier(true);
        assertEquals(ColumnarFieldType.STRING, supplier.columnarFields().fieldType(fieldInfo("category")));
        if (IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled() == false) {
            for (String field : List.of("size", "requests", "terms", "sorted", "count", "score")) {
                assertFalse(field, supplier.getDocValuesFormatForField(field) instanceof ColumNARDocValuesFormat);
                assertNull(field, supplier.columnarFields().numericTypeOf(field));
            }
            return;
        }
        assertThat(supplier.getDocValuesFormatForField("size"), instanceOf(ColumNARDocValuesFormat.class));
        assertThat(supplier.getDocValuesFormatForField("requests"), instanceOf(ColumNARDocValuesFormat.class));
        assertThat(supplier.getDocValuesFormatForField("terms"), instanceOf(ColumNARDocValuesFormat.class));
        // The index sort field too: ColumnarNumericSortField sorts the index by its column.
        assertThat(supplier.getDocValuesFormatForField("sorted"), instanceOf(ColumNARDocValuesFormat.class));
        assertEquals(ColumnarFieldType.LONG, supplier.columnarFields().fieldType(fieldInfo("size")));
        assertEquals(ColumnarFieldType.LONG, supplier.columnarFields().fieldType(fieldInfo("terms")));
        assertEquals(ColumnarFieldType.LONG, supplier.columnarFields().fieldType(fieldInfo("sorted")));
        for (String field : List.of("count", "score")) {
            assertFalse(field, supplier.getDocValuesFormatForField(field) instanceof ColumNARDocValuesFormat);
            assertNull(field, supplier.columnarFields().numericTypeOf(field));
        }
        expectThrows(IllegalStateException.class, () -> supplier.columnarFields().fieldType(fieldInfo("count")));
    }

    /** With the setting off, which is the default, no numeric field goes to ColumNAR. */
    public void testColumnarNumericCodecOffByDefault() throws IOException {
        final PerFieldFormatSupplier supplier = createColumnarNumericFormatSupplier(false);
        for (String field : List.of("size", "requests", "count", "score")) {
            assertFalse(field, supplier.getDocValuesFormatForField(field) instanceof ColumNARDocValuesFormat);
            assertNull(field, supplier.columnarFields().numericTypeOf(field));
        }
        assertThat(supplier.getDocValuesFormatForField("category"), instanceOf(ColumNARDocValuesFormat.class));
    }

    /** Counters and {@code @timestamp} mostly rise, so they take split-delta, as ES95 does for them; other longs the baseline. */
    public void testColumnarNumericPipelines() throws IOException {
        assumeTrue("behind a feature flag", IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled());
        final PerFieldFormatSupplier supplier = createColumnarNumericFormatSupplier(true);
        final int blockSize = ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE;
        final byte[] monotonic = NumericPipeline.monotonicLongPipeline(blockSize).transformIds();
        final byte[] baseline = NumericPipeline.defaultPipeline(blockSize).transformIds();
        assertArrayEquals(
            monotonic,
            supplier.columnarFields().numericPipeline("requests", ColumnarFieldType.LONG).build(blockSize).transformIds()
        );
        assertArrayEquals(
            monotonic,
            supplier.columnarFields().numericPipeline("@timestamp", ColumnarFieldType.LONG).build(blockSize).transformIds()
        );
        assertArrayEquals(
            baseline,
            supplier.columnarFields().numericPipeline("size", ColumnarFieldType.LONG).build(blockSize).transformIds()
        );
    }

    private PerFieldFormatSupplier createColumnarNumericFormatSupplier(boolean numericCodecEnabled) throws IOException {
        final Settings.Builder settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), randomColumnarMode())
            .put(IndexMetadata.SETTING_VERSION_CREATED, randomColumnarEligibleIndexVersion())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "sorted");
        // Without the feature flag the setting is unknown, but the mapper service doesn't validate it, so it's still put here
        // to show it's ignored.
        if (numericCodecEnabled || randomBoolean()) {
            settings.put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), numericCodecEnabled);
        }
        final MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings.build(), "test");
        mapperService.merge("type", new CompressedXContent(COLUMNAR_NUMERIC_MAPPING), MapperService.MergeReason.MAPPING_UPDATE);
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    private static FieldInfo fieldInfo(String name) {
        return new FieldInfo(
            name,
            0,
            false,
            false,
            false,
            IndexOptions.NONE,
            DocValuesType.BINARY,
            DocValuesSkipIndexType.NONE,
            -1,
            Map.of(),
            0,
            0,
            0,
            0,
            VectorEncoding.FLOAT32,
            VectorSimilarityFunction.EUCLIDEAN,
            false,
            false
        );
    }

    private static IndexMode randomColumnarMode() {
        return randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
    }

    private static IndexVersion randomColumnarEligibleIndexVersion() {
        return IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG, IndexVersion.current());
    }

    /** What the skip regions of a string column are, as the codec decides them from the field, the index sort and the version. */
    private enum Regions {
        /** The separators of a column in term order, which serve every query kind. */
        SEPARATORS,
        /** The Bloom filters of the chunks, for term and terms queries. */
        FILTERS,
        /** The bounds of the chunks, for range and prefix queries. */
        BOUNDS,
        /** Both of the above, each for the queries the other does not serve. */
        FILTERS_AND_BOUNDS,
        NONE
    }

    private static Regions regionsOf(final StringColumnOptions options) {
        if (options.enablePlainSkipIndex()) {
            assertEquals("separators take no filters", 0, options.membershipBitsPerValue());
            assertFalse("separators take no bounds", options.chunkRangesEnabled());
            return Regions.SEPARATORS;
        }
        final boolean filters = options.membershipBitsPerValue() > 0;
        final boolean bounds = options.chunkRangesEnabled();
        return filters ? (bounds ? Regions.FILTERS_AND_BOUNDS : Regions.FILTERS) : (bounds ? Regions.BOUNDS : Regions.NONE);
    }

    private static final String SKIP_REGIONS_MAPPING = """
        {
          "properties": {
            "group": { "type": "keyword", "index": false },
            "sorted_kw": { "type": "keyword", "index": false },
            "indexed_kw": { "type": "keyword", "index": true },
            "unsorted_kw": { "type": "keyword", "index": false },
            "unsorted_ip": { "type": "ip", "index": false }
          }
        }
        """;

    private StringColumnOptions skipRegionOptions(
        final IndexMode mode,
        final IndexVersion version,
        final List<String> sortFields,
        final String field
    ) throws IOException {
        final Settings.Builder settings = Settings.builder();
        settings.put(IndexSettings.MODE.getKey(), mode);
        settings.put(IndexMetadata.SETTING_VERSION_CREATED, version);
        if (sortFields.isEmpty() == false) {
            settings.putList(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), sortFields);
        }
        final MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings.build(), "test");
        mapperService.merge("type", new CompressedXContent(SKIP_REGIONS_MAPPING), MapperService.MergeReason.MAPPING_UPDATE);
        final PerFieldFormatSupplier supplier = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        return supplier.columnarFields().stringOptions(field, ColumnarFieldType.STRING);
    }

    /**
     * A field gets the separators when it is the primary sort field. Otherwise it gets the Bloom filters when it has no
     * index, and the bounds of its chunks when it also takes part in the index sort, which is what makes its values local.
     * Each needs an index created at or after its version, and the filters are behind a feature flag.
     */
    public void testTheSkipRegionsOfAStringColumnFollowTheFieldTheSortAndTheVersion() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final IndexMode mode = IndexMode.COLUMNAR;
        final IndexVersion both = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP,
            IndexVersion.current()
        );
        final IndexVersion filtersOnly = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_MEMBERSHIP_FILTER,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP)
        );
        final IndexVersion neither = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_NO_NULL_SLOTS,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)
        );
        final List<String> sort = List.of("group", "sorted_kw");

        assertEquals("the primary sort field", Regions.SEPARATORS, regionsOf(skipRegionOptions(mode, both, sort, "group")));
        assertEquals("a later sort field", Regions.FILTERS_AND_BOUNDS, regionsOf(skipRegionOptions(mode, both, sort, "sorted_kw")));
        assertEquals("a field outside the sort", Regions.FILTERS, regionsOf(skipRegionOptions(mode, both, sort, "unsorted_kw")));
        assertEquals("an ip field outside the sort", Regions.FILTERS, regionsOf(skipRegionOptions(mode, both, sort, "unsorted_ip")));
        assertEquals("a field with an index", Regions.NONE, regionsOf(skipRegionOptions(mode, both, sort, "indexed_kw")));
        assertEquals("no index sort", Regions.FILTERS, regionsOf(skipRegionOptions(mode, both, List.of(), "sorted_kw")));

        assertEquals("before the bounds", Regions.FILTERS, regionsOf(skipRegionOptions(mode, filtersOnly, sort, "sorted_kw")));
        assertEquals("before the filters", Regions.NONE, regionsOf(skipRegionOptions(mode, neither, sort, "sorted_kw")));
        assertEquals(
            "the primary field before the filters",
            Regions.SEPARATORS,
            regionsOf(skipRegionOptions(mode, neither, sort, "group"))
        );
    }

    public void testOnlyTheSeparatorsRemainWithoutTheFeatureFlag() throws IOException {
        assumeFalse("a build without the feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final List<String> sort = List.of("group", "sorted_kw");
        final IndexVersion version = IndexVersion.current();
        assertEquals(
            "the primary sort field",
            Regions.SEPARATORS,
            regionsOf(skipRegionOptions(IndexMode.COLUMNAR, version, sort, "group"))
        );
        for (String field : List.of("sorted_kw", "unsorted_kw", "unsorted_ip", "indexed_kw")) {
            assertEquals(field, Regions.NONE, regionsOf(skipRegionOptions(IndexMode.COLUMNAR, version, sort, field)));
        }
    }

    public void testASortFieldWithAnIndexKeepsNeitherFiltersNorBounds() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP,
            IndexVersion.current()
        );
        assertEquals(Regions.NONE, regionsOf(skipRegionOptions(IndexMode.COLUMNAR, version, List.of("group", "indexed_kw"), "indexed_kw")));
    }

    private PerFieldFormatSupplier createColumnarFormatSupplier(final IndexMode mode, final IndexVersion indexVersion) throws IOException {
        return createColumnarFormatSupplier(mode, indexVersion, COLUMNAR_MAPPING);
    }

    private PerFieldFormatSupplier createColumnarFormatSupplier(final IndexMode mode, final IndexVersion indexVersion, final String mapping)
        throws IOException {
        final Settings.Builder settings = Settings.builder();
        settings.put(IndexSettings.MODE.getKey(), mode);
        settings.put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion);
        final MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings.build(), "test");
        mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    private PerFieldFormatSupplier createFormatSupplierWithVersion(
        final IndexMode mode,
        final String mapping,
        final IndexVersion indexVersion
    ) throws IOException {
        return createFormatSupplierWithVersion(mode, mapping, indexVersion, true, true);
    }

    private PerFieldFormatSupplier createFormatSupplierWithVersion(
        final IndexMode mode,
        final String mapping,
        final IndexVersion indexVersion,
        final boolean es95Enabled,
        final boolean useTimeSeriesDocValuesFormat
    ) throws IOException {
        final Settings.Builder settings = Settings.builder();
        settings.put(IndexSettings.MODE.getKey(), mode);
        settings.put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion);
        if (mode == IndexMode.TIME_SERIES) {
            settings.put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "field");
        }
        if (useTimeSeriesDocValuesFormat) {
            settings.put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true);
        }
        settings.put(IndexSettings.TIME_SERIES_ES95_CODEC_ENABLED_SETTING.getKey(), es95Enabled);
        final MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), settings.build(), "test");
        mapperService.merge("type", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        return new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
    }

    private static boolean syntheticId(boolean timeSeries) {
        return timeSeries && randomBoolean();
    }

    public void testResolveFieldContextForOTelLongCounter() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_COUNTER_LONG_MAPPING);
        final FieldContext context = supplier.resolveFieldContext("packets", 512);
        assertEquals("packets", context.fieldName());
        assertEquals(512, context.blockSize());
        assertEquals(PipelineDescriptor.DataType.LONG, context.dataType());
        assertEquals(MetricRole.COUNTER, context.metricRole());
    }

    public void testResolveFieldContextForOTelLongGauge() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_COUNTER_LONG_MAPPING);
        final FieldContext context = supplier.resolveFieldContext("temperature", 512);
        assertEquals(PipelineDescriptor.DataType.LONG, context.dataType());
        assertEquals(MetricRole.GAUGE, context.metricRole());
    }

    private static final String OTEL_DOUBLE_GAUGE_MAPPING = """
        {
            "_data_stream_timestamp": {
                "enabled": true
            },
            "properties": {
                "@timestamp": {
                    "type": "date"
                },
                "field": {
                    "type": "keyword",
                    "time_series_dimension": true
                },
                "cpu_usage": {
                    "type": "double",
                    "time_series_metric": "gauge"
                }
            }
        }
        """;

    public void testResolveFieldContextForOTelDoubleGauge() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_DOUBLE_GAUGE_MAPPING);
        final FieldContext context = supplier.resolveFieldContext("cpu_usage", 512);
        assertEquals(PipelineDescriptor.DataType.DOUBLE, context.dataType());
        assertEquals(MetricRole.GAUGE, context.metricRole());
    }

    public void testResolveFieldContextMarksDimensions() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_DOUBLE_GAUGE_MAPPING);
        assertTrue(supplier.resolveFieldContext("field", 512).isDimension());
        assertFalse(supplier.resolveFieldContext("cpu_usage", 512).isDimension());
        assertFalse(supplier.resolveFieldContext("@timestamp", 512).isDimension());
        assertFalse(supplier.resolveFieldContext("absent_field", 512).isDimension());
    }

    public void testResolveFieldContextForTimestampDateField() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_COUNTER_LONG_MAPPING);
        final FieldContext context = supplier.resolveFieldContext("@timestamp", 512);
        assertEquals(PipelineDescriptor.DataType.LONG, context.dataType());
        assertNull(context.metricRole());
    }

    public void testResolveFieldContextForUnknownFieldLeavesMetadataNull() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplier(IndexMode.TIME_SERIES, OTEL_COUNTER_LONG_MAPPING);
        final FieldContext context = supplier.resolveFieldContext("absent_field", 512);
        assertNull(context.dataType());
        assertNull(context.metricRole());
    }

    public void testCounterFieldGetsES95FormatThroughSupplier() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
            IndexMode.TIME_SERIES,
            OTEL_COUNTER_LONG_MAPPING,
            IndexVersion.current()
        );
        final DocValuesFormat format = supplier.getDocValuesFormatForField("packets");
        assertThat(format, instanceOf(ES95TSDBDocValuesFormat.class));
    }

    public void testDoubleGaugeFieldGetsES95FormatAndAlpRouting() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
            IndexMode.TIME_SERIES,
            OTEL_DOUBLE_GAUGE_MAPPING,
            IndexVersion.current()
        );
        final DocValuesFormat format = supplier.getDocValuesFormatForField("cpu_usage");
        assertThat(format, instanceOf(ES95TSDBDocValuesFormat.class));

        final FieldContext context = supplier.resolveFieldContext("cpu_usage", 512);
        final PipelineConfig config = StaticPipelineConfigResolver.INSTANCE.resolve(context);
        assertEquals("alpDouble>delta>offset>gcd>bitPack", config.describeStages());
    }

    public void testGetDocValuesFormatForFieldReturnsSameInstanceAcrossCalls() throws IOException {
        final PerFieldFormatSupplier supplier = createFormatSupplierWithVersion(
            IndexMode.TIME_SERIES,
            OTEL_COUNTER_LONG_MAPPING,
            IndexVersion.current()
        );
        final DocValuesFormat a = supplier.getDocValuesFormatForField("packets");
        final DocValuesFormat b = supplier.getDocValuesFormatForField("temperature");
        assertSame(a, b);
    }
}
