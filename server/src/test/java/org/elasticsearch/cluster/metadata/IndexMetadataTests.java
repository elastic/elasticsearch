/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.admin.indices.rollover.MaxAgeCondition;
import org.elasticsearch.action.admin.indices.rollover.MaxDocsCondition;
import org.elasticsearch.action.admin.indices.rollover.MaxPrimaryShardDocsCondition;
import org.elasticsearch.action.admin.indices.rollover.MaxPrimaryShardSizeCondition;
import org.elasticsearch.action.admin.indices.rollover.MaxSizeCondition;
import org.elasticsearch.action.admin.indices.rollover.OptimalShardCountCondition;
import org.elasticsearch.action.admin.indices.rollover.RolloverInfo;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.shard.IndexLongFieldRange;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardLongFieldRange;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_HIDDEN_SETTING;
import static org.elasticsearch.cluster.metadata.IndexMetadata.parseIndexNameCounter;
import static org.elasticsearch.index.IndexModule.INDEX_STORE_TYPE_SETTING;
import static org.elasticsearch.index.IndexSettings.DEFAULT_FIELD_SETTING;
import static org.elasticsearch.snapshots.SearchableSnapshotsSettings.SNAPSHOT_PARTIAL_SETTING;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class IndexMetadataTests extends ESTestCase {

    private static final Settings STATELESS_NODE = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();

    private static final TransportVersion ESQL_FAILURE_FROM_REMOTE = TransportVersion.fromName("esql_failure_from_remote");

    @Override
    protected NamedWriteableRegistry writableRegistry() {
        return new NamedWriteableRegistry(IndicesModule.getNamedWriteables());
    }

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        return new NamedXContentRegistry(IndicesModule.getNamedXContents());
    }

    @SuppressForbidden(reason = "Use IndexMetadata#getForecastedWriteLoad to ensure that the serialized value is correct")
    public void testIndexMetadataSerialization() throws IOException {
        Integer numShard = randomFrom(1, 2, 4, 8, 16);
        int numberOfReplicas = randomIntBetween(0, 10);
        final boolean system = randomBoolean();
        Map<String, String> customMap = new HashMap<>();
        customMap.put(randomAlphaOfLength(5), randomAlphaOfLength(10));
        customMap.put(randomAlphaOfLength(10), randomAlphaOfLength(15));
        IndexVersion mappingsUpdatedVersion = IndexVersionUtils.randomVersion();
        IndexMetadataStats indexStats = randomBoolean() ? randomIndexStats(numShard) : null;
        Double indexWriteLoadForecast = randomBoolean() ? randomDoubleBetween(0.0, 128, true) : null;
        Long shardSizeInBytesForecast = randomBoolean() ? randomLongBetween(1024, 10240) : null;
        Map<String, InferenceFieldMetadata> inferenceFields = randomInferenceFields();
        IndexReshardingMetadata reshardingMetadata = randomBoolean() ? randomIndexReshardingMetadata(numShard) : null;

        IndexMetadata metadata = IndexMetadata.builder("foo")
            .settings(indexSettings(numShard, numberOfReplicas).put("index.version.created", 1))
            .transportVersion(TransportVersion.current())
            .creationDate(randomLong())
            .primaryTerm(0, 2)
            .setRoutingNumShards(32)
            .system(system)
            .putCustom("my_custom", customMap)
            .putRolloverInfo(
                new RolloverInfo(
                    randomAlphaOfLength(5),
                    List.of(
                        new MaxAgeCondition(TimeValue.timeValueMillis(randomNonNegativeLong())),
                        new MaxDocsCondition(randomNonNegativeLong()),
                        new MaxSizeCondition(ByteSizeValue.ofBytes(randomNonNegativeLong())),
                        new MaxPrimaryShardSizeCondition(ByteSizeValue.ofBytes(randomNonNegativeLong())),
                        new MaxPrimaryShardDocsCondition(randomNonNegativeLong()),
                        new OptimalShardCountCondition(3)
                    ),
                    randomNonNegativeLong()
                )
            )
            .mappingsUpdatedVersion(mappingsUpdatedVersion)
            .stats(indexStats)
            .indexWriteLoadForecast(indexWriteLoadForecast)
            .shardSizeInBytesForecast(shardSizeInBytesForecast)
            .putInferenceFields(inferenceFields)
            .eventIngestedRange(
                randomFrom(
                    IndexLongFieldRange.UNKNOWN,
                    IndexLongFieldRange.EMPTY,
                    IndexLongFieldRange.NO_SHARDS,
                    IndexLongFieldRange.NO_SHARDS.extendWithShardRange(0, 1, ShardLongFieldRange.of(5000000, 5500000))
                )
            )
            .reshardingMetadata(reshardingMetadata)
            .build();
        assertEquals(system, metadata.isSystem());

        final XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        IndexMetadata.FORMAT.toXContent(builder, metadata);
        builder.endObject();
        final IndexMetadata fromXContentMeta;
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, BytesReference.bytes(builder))) {
            fromXContentMeta = IndexMetadata.fromXContent(parser);
        }
        assertEquals(
            "expected: " + Strings.toString(metadata) + "\nactual  : " + Strings.toString(fromXContentMeta),
            metadata,
            fromXContentMeta
        );
        assertEquals(metadata.hashCode(), fromXContentMeta.hashCode());

        assertEquals(metadata.getTransportVersion(), fromXContentMeta.getTransportVersion());
        assertEquals(metadata.getNumberOfReplicas(), fromXContentMeta.getNumberOfReplicas());
        assertEquals(metadata.getNumberOfShards(), fromXContentMeta.getNumberOfShards());
        assertEquals(metadata.getCreationVersion(), fromXContentMeta.getCreationVersion());
        assertEquals(metadata.getCompatibilityVersion(), fromXContentMeta.getCompatibilityVersion());
        assertEquals(metadata.getRoutingNumShards(), fromXContentMeta.getRoutingNumShards());
        assertEquals(metadata.getRolloverInfos(), fromXContentMeta.getRolloverInfos());
        assertEquals(metadata.getCreationDate(), fromXContentMeta.getCreationDate());
        assertEquals(metadata.getRoutingFactor(), fromXContentMeta.getRoutingFactor());
        assertEquals(metadata.primaryTerm(0), fromXContentMeta.primaryTerm(0));
        assertEquals(metadata.getMappingsUpdatedVersion(), fromXContentMeta.getMappingsUpdatedVersion());
        assertEquals(metadata.isSystem(), fromXContentMeta.isSystem());
        Map<String, DiffableStringMap> expectedCustom = Map.of("my_custom", new DiffableStringMap(customMap));
        assertEquals(metadata.getCustomData(), expectedCustom);
        assertEquals(metadata.getCustomData(), fromXContentMeta.getCustomData());
        assertEquals(metadata.getStats(), fromXContentMeta.getStats());
        assertEquals(metadata.getForecastedWriteLoad(), fromXContentMeta.getForecastedWriteLoad());
        assertEquals(metadata.getForecastedShardSizeInBytes(), fromXContentMeta.getForecastedShardSizeInBytes());
        assertEquals(metadata.getInferenceFields(), fromXContentMeta.getInferenceFields());
        assertEquals(metadata.getReshardingMetadata(), fromXContentMeta.getReshardingMetadata());

        final BytesStreamOutput out = new BytesStreamOutput();
        metadata.writeTo(out);
        try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), writableRegistry())) {
            IndexMetadata deserialized = IndexMetadata.readFrom(in);
            assertEquals(metadata, deserialized);
            assertEquals(metadata.hashCode(), deserialized.hashCode());

            assertEquals(metadata.getTransportVersion(), deserialized.getTransportVersion());
            assertEquals(metadata.getNumberOfReplicas(), deserialized.getNumberOfReplicas());
            assertEquals(metadata.getNumberOfShards(), deserialized.getNumberOfShards());
            assertEquals(metadata.getCreationVersion(), deserialized.getCreationVersion());
            assertEquals(metadata.getCompatibilityVersion(), deserialized.getCompatibilityVersion());
            assertEquals(metadata.getRoutingNumShards(), deserialized.getRoutingNumShards());
            assertEquals(metadata.getCreationDate(), deserialized.getCreationDate());
            assertEquals(metadata.getRoutingFactor(), deserialized.getRoutingFactor());
            assertEquals(metadata.primaryTerm(0), deserialized.primaryTerm(0));
            assertEquals(metadata.getRolloverInfos(), deserialized.getRolloverInfos());
            assertEquals(deserialized.getCustomData(), expectedCustom);
            assertEquals(metadata.getCustomData(), deserialized.getCustomData());
            assertEquals(metadata.getMappingsUpdatedVersion(), deserialized.getMappingsUpdatedVersion());
            assertEquals(metadata.isSystem(), deserialized.isSystem());
            assertEquals(metadata.getStats(), deserialized.getStats());
            assertEquals(metadata.getForecastedWriteLoad(), deserialized.getForecastedWriteLoad());
            assertEquals(metadata.getForecastedShardSizeInBytes(), deserialized.getForecastedShardSizeInBytes());
            assertEquals(metadata.getInferenceFields(), deserialized.getInferenceFields());
            assertEquals(metadata.getEventIngestedRange(), deserialized.getEventIngestedRange());
            assertEquals(metadata.getReshardingMetadata(), deserialized.getReshardingMetadata());
        }
    }

    public void testIndexMetadataFromXContentParsingWithoutEventIngestedField() throws IOException {
        Integer numShard = randomFrom(1, 2, 4, 8, 16);
        int numberOfReplicas = randomIntBetween(0, 10);
        final boolean system = randomBoolean();
        Map<String, String> customMap = new HashMap<>();
        customMap.put(randomAlphaOfLength(5), randomAlphaOfLength(10));
        customMap.put(randomAlphaOfLength(10), randomAlphaOfLength(15));
        IndexMetadataStats indexStats = randomBoolean() ? randomIndexStats(numShard) : null;
        Double indexWriteLoadForecast = randomBoolean() ? randomDoubleBetween(0.0, 128, true) : null;
        Long shardSizeInBytesForecast = randomBoolean() ? randomLongBetween(1024, 10240) : null;
        Map<String, InferenceFieldMetadata> inferenceFields = randomInferenceFields();

        IndexMetadata metadata = IndexMetadata.builder("foo")
            .settings(indexSettings(numShard, numberOfReplicas).put("index.version.created", 1))
            .transportVersion(TransportVersion.current())
            .creationDate(randomLong())
            .primaryTerm(0, 2)
            .setRoutingNumShards(32)
            .system(system)
            .putCustom("my_custom", customMap)
            .putRolloverInfo(
                new RolloverInfo(
                    randomAlphaOfLength(5),
                    List.of(
                        new MaxAgeCondition(TimeValue.timeValueMillis(randomNonNegativeLong())),
                        new MaxDocsCondition(randomNonNegativeLong()),
                        new MaxSizeCondition(ByteSizeValue.ofBytes(randomNonNegativeLong())),
                        new MaxPrimaryShardSizeCondition(ByteSizeValue.ofBytes(randomNonNegativeLong())),
                        new MaxPrimaryShardDocsCondition(randomNonNegativeLong()),
                        new OptimalShardCountCondition(3)
                    ),
                    randomNonNegativeLong()
                )
            )
            .stats(indexStats)
            .indexWriteLoadForecast(indexWriteLoadForecast)
            .shardSizeInBytesForecast(shardSizeInBytesForecast)
            .putInferenceFields(inferenceFields)
            .eventIngestedRange(
                randomFrom(
                    IndexLongFieldRange.UNKNOWN,
                    IndexLongFieldRange.EMPTY,
                    IndexLongFieldRange.NO_SHARDS,
                    IndexLongFieldRange.NO_SHARDS.extendWithShardRange(0, 1, ShardLongFieldRange.of(5000000, 5500000))
                )
            )
            .build();
        assertEquals(system, metadata.isSystem());

        final XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        IndexMetadata.FORMAT.toXContent(builder, metadata);
        builder.endObject();

        // convert XContent to a map and remove the IndexMetadata.KEY_EVENT_INGESTED_RANGE entry
        // to simulate IndexMetadata from an older cluster version (before TransportVersions.EVENT_INGESTED_RANGE_IN_CLUSTER_STATE)
        Map<String, Object> indexMetadataMap = XContentHelper.convertToMap(BytesReference.bytes(builder), true, XContentType.JSON).v2();

        @SuppressWarnings("unchecked")
        Map<String, Object> inner = (Map<String, Object>) indexMetadataMap.get("foo");
        assertTrue(inner.containsKey(IndexMetadata.KEY_EVENT_INGESTED_RANGE));
        inner.remove(IndexMetadata.KEY_EVENT_INGESTED_RANGE);
        // validate that the IndexMetadata.KEY_EVENT_INGESTED_RANGE has been removed before calling fromXContent
        assertFalse(inner.containsKey(IndexMetadata.KEY_EVENT_INGESTED_RANGE));

        IndexMetadata fromXContentMeta;
        XContentParserConfiguration config = XContentParserConfiguration.EMPTY.withRegistry(xContentRegistry())
            .withDeprecationHandler(LoggingDeprecationHandler.INSTANCE);
        try (XContentParser xContentParser = XContentHelper.mapToXContentParser(config, indexMetadataMap);) {
            fromXContentMeta = IndexMetadata.fromXContent(xContentParser);
        }

        assertEquals(IndexLongFieldRange.NO_SHARDS, fromXContentMeta.getTimestampRange());
        // should come back as UNKNOWN when missing from IndexMetadata XContent
        assertEquals(IndexLongFieldRange.UNKNOWN, fromXContentMeta.getEventIngestedRange());

        // check a few other fields to ensure the parsing worked as expected
        assertEquals(
            "expected: " + Strings.toString(metadata) + "\nactual  : " + Strings.toString(fromXContentMeta),
            metadata,
            fromXContentMeta
        );
        assertEquals(metadata.hashCode(), fromXContentMeta.hashCode());
        assertEquals(metadata.getTransportVersion(), fromXContentMeta.getTransportVersion());
        assertEquals(metadata.getNumberOfReplicas(), fromXContentMeta.getNumberOfReplicas());
        assertEquals(metadata.getNumberOfShards(), fromXContentMeta.getNumberOfShards());
        assertEquals(metadata.getCreationVersion(), fromXContentMeta.getCreationVersion());
        Map<String, DiffableStringMap> expectedCustom = Map.of("my_custom", new DiffableStringMap(customMap));
        assertEquals(metadata.getCustomData(), expectedCustom);
        assertEquals(metadata.getCustomData(), fromXContentMeta.getCustomData());
        assertEquals(metadata.getStats(), fromXContentMeta.getStats());
    }

    public void testGetRoutingFactor() {
        Integer numShard = randomFrom(1, 2, 4, 8, 16);
        int routingFactor = IndexMetadata.getRoutingFactor(32, numShard);
        assertEquals(routingFactor * numShard, 32);

        Integer brokenNumShards = randomFrom(3, 5, 9, 12, 29, 42);
        expectThrows(IllegalArgumentException.class, () -> IndexMetadata.getRoutingFactor(32, brokenNumShards));
    }

    public void testSelectShrinkShards() {
        int version = randomBoolean()
            ? randomIntBetween(IndexVersions.MOD_ROUTING_FUNCTION.id(), IndexVersion.current().id())
            : randomIntBetween(IndexVersions.FIRST_DETACHED_INDEX_VERSION.id(), IndexVersions.MOD_ROUTING_FUNCTION.id() - 1);
        boolean postModRoutingFunction = version >= IndexVersions.MOD_ROUTING_FUNCTION.id();

        int numberOfReplicas = randomIntBetween(0, 10);
        IndexMetadata metadata = IndexMetadata.builder("foo")
            .settings(indexSettings(32, numberOfReplicas).put("index.version.created", version))
            .creationDate(randomLong())
            .build();
        Set<ShardId> shardIds = IndexMetadata.selectShrinkShards(0, metadata, 8);
        assertEquals(
            shardIds,
            Sets.newHashSet(
                new ShardId(metadata.getIndex(), 0),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 8 : 1),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 16 : 2),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 24 : 3)
            )
        );
        shardIds = IndexMetadata.selectShrinkShards(1, metadata, 8);
        assertEquals(
            shardIds,
            Sets.newHashSet(
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 1 : 4),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 9 : 5),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 17 : 6),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 25 : 7)
            )
        );
        shardIds = IndexMetadata.selectShrinkShards(7, metadata, 8);
        assertEquals(
            shardIds,
            Sets.newHashSet(
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 7 : 28),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 15 : 29),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 23 : 30),
                new ShardId(metadata.getIndex(), postModRoutingFunction ? 31 : 31)
            )
        );

        assertEquals(
            "the number of target shards (8) must be greater than the shard id: 8",
            expectThrows(IllegalArgumentException.class, () -> IndexMetadata.selectShrinkShards(8, metadata, 8)).getMessage()
        );
    }

    public void testSelectResizeShards() {
        int numTargetShards = randomFrom(4, 6, 8, 12);

        IndexMetadata split = IndexMetadata.builder("foo")
            .settings(indexSettings(2, 0).put("index.version.created", 1))
            .creationDate(randomLong())
            .setRoutingNumShards(numTargetShards * 2)
            .build();

        IndexMetadata shrink = IndexMetadata.builder("foo")
            .settings(indexSettings(32, 0).put("index.version.created", 1))
            .creationDate(randomLong())
            .build();
        int shard = randomIntBetween(0, numTargetShards - 1);
        assertEquals(
            Collections.singleton(IndexMetadata.selectSplitShard(shard, split, numTargetShards)),
            IndexMetadata.selectRecoverFromShards(shard, split, numTargetShards)
        );

        numTargetShards = randomFrom(1, 2, 4, 8, 16);
        shard = randomIntBetween(0, numTargetShards - 1);
        assertEquals(
            IndexMetadata.selectShrinkShards(shard, shrink, numTargetShards),
            IndexMetadata.selectRecoverFromShards(shard, shrink, numTargetShards)
        );

        IndexMetadata.selectRecoverFromShards(0, shrink, 32);
    }

    public void testSelectSplitShard() {
        int version = randomBoolean()
            ? IndexVersions.MOD_ROUTING_FUNCTION.id()
            : randomIntBetween(IndexVersions.FIRST_DETACHED_INDEX_VERSION.id(), IndexVersions.MOD_ROUTING_FUNCTION.id() - 1);
        boolean postModRoutingFunction = version >= IndexVersions.MOD_ROUTING_FUNCTION.id();
        IndexMetadata metadata = IndexMetadata.builder("foo")
            .settings(indexSettings(2, 0).put("index.version.created", version))
            .creationDate(randomLong())
            .setRoutingNumShards(4)
            .build();
        ShardId shardId = IndexMetadata.selectSplitShard(0, metadata, 4);
        assertEquals(0, shardId.getId());
        shardId = IndexMetadata.selectSplitShard(1, metadata, 4);
        assertEquals(postModRoutingFunction ? 1 : 0, shardId.getId());
        shardId = IndexMetadata.selectSplitShard(2, metadata, 4);
        assertEquals(postModRoutingFunction ? 0 : 1, shardId.getId());
        shardId = IndexMetadata.selectSplitShard(3, metadata, 4);
        assertEquals(1, shardId.getId());

        assertEquals(
            "the number of target shards (0) must be greater than the shard id: 0",
            expectThrows(IllegalArgumentException.class, () -> IndexMetadata.selectSplitShard(0, metadata, 0)).getMessage()
        );

        assertEquals(
            "the number of source shards [2] must be a factor of [3]",
            expectThrows(IllegalArgumentException.class, () -> IndexMetadata.selectSplitShard(0, metadata, 3)).getMessage()
        );

        assertEquals(
            "the number of routing shards [4] must be a multiple of the target shards [8]",
            expectThrows(IllegalStateException.class, () -> IndexMetadata.selectSplitShard(0, metadata, 8)).getMessage()
        );
    }

    public void testIndexFormat() {
        Settings defaultSettings = indexSettings(1, 1).put("index.version.created", 1).build();
        // matching version
        {
            IndexMetadata metadata = IndexMetadata.builder("foo")
                .settings(
                    Settings.builder()
                        .put(defaultSettings)
                        // intentionally not using the constant, so upgrading requires you to look at this test
                        // where you have to update this part and the next one
                        .put("index.format", 6)
                        .build()
                )
                .build();

            assertThat(metadata.getSettings().getAsInt(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 0), is(6));
        }

        // no setting configured
        {
            IndexMetadata metadata = IndexMetadata.builder("foo").settings(Settings.builder().put(defaultSettings).build()).build();
            assertThat(metadata.getSettings().getAsInt(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), 0), is(0));
        }
    }

    public void testNumberOfRoutingShards() {
        Settings build = Settings.builder().put("index.number_of_shards", 5).put("index.number_of_routing_shards", 10).build();
        assertEquals(10, IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(build).intValue());

        build = Settings.builder().put("index.number_of_shards", 5).put("index.number_of_routing_shards", 5).build();
        assertEquals(5, IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(build).intValue());

        int numShards = randomIntBetween(1, 10);
        build = Settings.builder().put("index.number_of_shards", numShards).build();
        assertEquals(numShards, IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(build).intValue());

        Settings lessThanSettings = Settings.builder().put("index.number_of_shards", 8).put("index.number_of_routing_shards", 4).build();
        IllegalArgumentException iae = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(lessThanSettings)
        );
        assertEquals("index.number_of_routing_shards [4] must be >= index.number_of_shards [8]", iae.getMessage());

        Settings notAFactorySettings = Settings.builder().put("index.number_of_shards", 2).put("index.number_of_routing_shards", 3).build();
        iae = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.get(notAFactorySettings)
        );
        assertEquals("the number of source shards [2] must be a factor of [3]", iae.getMessage());
        assertWarnings(
            "[index.number_of_routing_shards] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the deprecation documentation for the next major version."
        );
    }

    public void testMissingNumberOfShards() {
        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> IndexMetadata.builder("test").build());
        assertThat(e.getMessage(), containsString("must specify number of shards for index [test]"));
    }

    public void testNumberOfShardsIsNotZero() {
        runTestNumberOfShardsIsPositive(0);
    }

    public void testNumberOfShardsIsNotNegative() {
        runTestNumberOfShardsIsPositive(-randomIntBetween(1, Integer.MAX_VALUE));
    }

    private void runTestNumberOfShardsIsPositive(final int numberOfShards) {
        final Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, numberOfShards).build();
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.builder("test").settings(settings).build()
        );
        assertThat(
            e.getMessage(),
            equalTo("Failed to parse value [" + numberOfShards + "] for setting [index.number_of_shards] must be >= 1")
        );
    }

    public void testMissingCreatedVersion() {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
            .build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.builder("test").settings(settings).build()
        );
        assertThat(e.getMessage(), containsString("[index.version.created] is not present"));
    }

    public void testMissingNumberOfReplicas() {
        final Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, randomIntBetween(1, 8)).build();
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.builder("test").settings(settings).build()
        );
        assertThat(e.getMessage(), containsString("must specify number of replicas for index [test]"));
    }

    public void testNumberOfReplicasIsNonNegative() {
        final int numberOfReplicas = -randomIntBetween(1, Integer.MAX_VALUE);
        final Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, randomIntBetween(1, 8))
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, numberOfReplicas)
            .build();
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> IndexMetadata.builder("test").settings(settings).build()
        );
        assertThat(
            e.getMessage(),
            equalTo("Failed to parse value [" + numberOfReplicas + "] for setting [index.number_of_replicas] must be >= 0")
        );
    }

    public void testParseIndexNameReturnsCounter() {
        assertThat(parseIndexNameCounter(".ds-logs-000003"), is(3));
        assertThat(parseIndexNameCounter("shrink-logs-000003"), is(3));
    }

    public void testParseIndexNameSupportsDateMathPattern() {
        assertThat(parseIndexNameCounter("<logs-{now/d}-1>"), is(1));
    }

    public void testParseIndexNameThrowExceptionWhenNoSeparatorIsPresent() {
        try {
            parseIndexNameCounter("testIndexNameWithoutDash");
            fail("expected to fail as the index name contains no - separator");
        } catch (IllegalArgumentException e) {
            assertThat(e.getMessage(), is("no - separator found in index name [testIndexNameWithoutDash]"));
        }
    }

    public void testParseIndexNameCannotFormatNumber() {
        try {
            parseIndexNameCounter("testIndexName-000a2");
            fail("expected to fail as the index name doesn't end with digits");
        } catch (IllegalArgumentException e) {
            assertThat(e.getMessage(), is("unable to parse the index name [testIndexName-000a2] to extract the counter"));
        }
    }

    public void testIsHidden() {
        Settings.Builder settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0);
        IndexMetadata indexMetadata = IndexMetadata.builder("test").settings(settings).build();
        assertFalse(indexMetadata.isHidden());

        settings.put(INDEX_HIDDEN_SETTING.getKey(), "false");
        indexMetadata = IndexMetadata.builder(indexMetadata).settings(settings).build();
        assertFalse(indexMetadata.isHidden());

        settings.put(INDEX_HIDDEN_SETTING.getKey(), "true");
        indexMetadata = IndexMetadata.builder(indexMetadata).settings(settings).build();
        assertTrue(indexMetadata.isHidden());

        indexMetadata = IndexMetadata.builder(indexMetadata).build();
        assertTrue(indexMetadata.isHidden()); // preserved if settings unchanged
    }

    public void testGetTierPreference() {
        final Settings indexSettings = indexSettingsWithDataTier("data_warm,data_cold");
        final IndexMetadata indexMetadata = IndexMetadata.builder("myindex").settings(indexSettings).build();
        assertThat(indexMetadata.getTierPreference(), is(DataTier.parseTierList(DataTier.TIER_PREFERENCE_SETTING.get(indexSettings))));
        assertThat(indexMetadata.getTierPreference(), is(List.of(DataTier.DATA_WARM, DataTier.DATA_COLD)));

    }

    public void testBuildsWithBrokenTierPreference() {
        final Settings indexSettings = indexSettingsWithDataTier("broken_tier");
        final IndexMetadata indexMetadata = IndexMetadata.builder("myindex").settings(indexSettings).build();
        expectThrows(IllegalArgumentException.class, indexMetadata::getTierPreference);
    }

    public void testLifeCyclePolicyName() {
        Settings.Builder settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0);
        IndexMetadata idxMeta1 = IndexMetadata.builder("test").settings(settings).build();

        // null means no policy
        assertNull(idxMeta1.getLifecyclePolicyName());

        IndexMetadata idxMeta2 = IndexMetadata.builder(idxMeta1)
            .settings(settings.put(IndexMetadata.LIFECYCLE_NAME, "some_policy").build())
            .build();

        assertThat(idxMeta2.getLifecyclePolicyName(), equalTo("some_policy"));
    }

    public void testIndexAndAliasWithSameName() {
        {
            final IllegalArgumentException iae = expectThrows(
                IllegalArgumentException.class,
                () -> IndexMetadata.builder("index")
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .putAlias(AliasMetadata.builder("index").build())
                    .build(randomBoolean())
            );
            assertEquals("alias name [index] self-conflicts with index name", iae.getMessage());
        }
        {
            final IllegalArgumentException iae = expectThrows(
                IllegalArgumentException.class,
                () -> IndexMetadata.builder("index")
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersions.V_8_5_0))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .putAlias(AliasMetadata.builder("index").build())
                    .build(false)
            );
            assertEquals("alias name [index] self-conflicts with index name", iae.getMessage());
        }
    }

    public void testRepairIndexAndAliasWithSameName() {
        final IndexMetadata indexMetadata = IndexMetadata.builder("index")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersions.V_8_5_0))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("index").build())
            .build(true);
        assertThat(indexMetadata.getAliases(), hasKey("index-alias-corrupted-by-8-5"));
    }

    public void testPartialIndexReceivesDataFrozenTierPreference() {
        {
            // missing data tier preference is configured to data_frozen
            final IndexMetadata indexMetadata = IndexMetadata.builder("index")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(INDEX_STORE_TYPE_SETTING.getKey(), "snapshot")
                        .put(SNAPSHOT_PARTIAL_SETTING.getKey(), true)
                )
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build(false);
            assertThat(indexMetadata.getSettings().get(DataTier.TIER_PREFERENCE), nullValue());
            assertThat(indexMetadata.getTierPreference(), is(IndexMetadata.PARTIALLY_MOUNTED_INDEX_TIER_PREFERENCE));
        }

        {
            // wrong data tier preference is changed to data_frozen in the IndexMetadata@tierPreference but not in the actual setting
            final IndexMetadata indexMetadata = IndexMetadata.builder("index")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(DataTier.TIER_PREFERENCE, DataTier.DATA_CONTENT)
                        .put(INDEX_STORE_TYPE_SETTING.getKey(), "snapshot")
                        .put(SNAPSHOT_PARTIAL_SETTING.getKey(), true)
                )
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build(false);
            assertThat(indexMetadata.getSettings().get(DataTier.TIER_PREFERENCE), is(DataTier.DATA_CONTENT));
            assertThat(indexMetadata.getTierPreference(), is(IndexMetadata.PARTIALLY_MOUNTED_INDEX_TIER_PREFERENCE));
        }

        {
            // regular indices do not receive a tier preference when building the index metadata
            // (we have other ways to make sure they have a tier preference)
            final IndexMetadata indexMetadata = IndexMetadata.builder("index")
                .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()))
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build(false);
            assertThat(DataTier.TIER_PREFERENCE_SETTING.exists(indexMetadata.getSettings()), is(false));
        }
    }

    public void testInferenceFieldMetadata() {
        Settings.Builder settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0);
        IndexMetadata idxMeta1 = IndexMetadata.builder("test").settings(settings).build();
        assertTrue(idxMeta1.getInferenceFields().isEmpty());

        Map<String, InferenceFieldMetadata> dynamicFields = randomInferenceFields();
        IndexMetadata idxMeta2 = IndexMetadata.builder(idxMeta1).putInferenceFields(dynamicFields).build();
        assertThat(idxMeta2.getInferenceFields(), equalTo(dynamicFields));
    }

    public void testGetMatchingInferenceFields() {
        final String inferenceField1 = "inference-field-1";
        final String inferenceField2 = "inference-field-2";
        final String inferenceField3 = "inference-field-3";
        final Map<String, InferenceFieldMetadata> inferenceFields = Map.of(
            inferenceField1,
            randomInferenceFieldMetadata(inferenceField1),
            inferenceField2,
            randomInferenceFieldMetadata(inferenceField2),
            inferenceField3,
            randomInferenceFieldMetadata(inferenceField3)
        );

        Settings.Builder settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0);
        IndexMetadata indexMetadata = IndexMetadata.builder("test").settings(settings).putInferenceFields(inferenceFields).build();

        final Map<String, Float> fieldPatternMap = Map.of(inferenceField1, 1.5f, "inference-field-*", 2.0f, "*-field-3", 1.75f);

        // Explicit matches only
        assertThat(
            indexMetadata.getMatchingInferenceFields(fieldPatternMap, false, false),
            equalTo(Map.of(inferenceFields.get(inferenceField1), 1.5f))
        );

        // Resolve wildcards
        assertThat(
            indexMetadata.getMatchingInferenceFields(fieldPatternMap, true, false),
            equalTo(
                Map.of(
                    inferenceFields.get(inferenceField1),
                    3.0f,
                    inferenceFields.get(inferenceField2),
                    2.0f,
                    inferenceFields.get(inferenceField3),
                    3.5f
                )
            )
        );
    }

    public void testGetMatchingInferenceFieldsUsingDefaultFields() {
        final String inferenceField1 = "inference-field-1";
        final String inferenceField2 = "inference-field-2";
        final String inferenceField3 = "inference-field-3";
        final Map<String, InferenceFieldMetadata> inferenceFields = Map.of(
            inferenceField1,
            randomInferenceFieldMetadata(inferenceField1),
            inferenceField2,
            randomInferenceFieldMetadata(inferenceField2),
            inferenceField3,
            randomInferenceFieldMetadata(inferenceField3)
        );

        Settings.Builder index1Settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0).putList(
            DEFAULT_FIELD_SETTING.getKey(),
            List.of(inferenceField1 + "^1.5", "inference-field-*^2.0", "*-field-3^1.75")
        );
        IndexMetadata index1Metadata = IndexMetadata.builder("test1").settings(index1Settings).putInferenceFields(inferenceFields).build();

        Settings.Builder index2Settings = indexSettings(IndexVersion.current(), randomIntBetween(1, 8), 0);
        IndexMetadata index2Metadata = IndexMetadata.builder("test2").settings(index2Settings).putInferenceFields(inferenceFields).build();

        // Explicit matches only
        assertThat(
            index1Metadata.getMatchingInferenceFields(Map.of(), false, true),
            equalTo(Map.of(inferenceFields.get(inferenceField1), 1.5f))
        );
        assertThat(index2Metadata.getMatchingInferenceFields(Map.of(), false, true), equalTo(Map.of()));

        // Resolve wildcards
        assertThat(
            index1Metadata.getMatchingInferenceFields(Map.of(), true, true),
            equalTo(
                Map.of(
                    inferenceFields.get(inferenceField1),
                    3.0f,
                    inferenceFields.get(inferenceField2),
                    2.0f,
                    inferenceFields.get(inferenceField3),
                    3.5f
                )
            )
        );
        assertThat(
            index2Metadata.getMatchingInferenceFields(Map.of(), true, true),
            equalTo(
                Map.of(
                    inferenceFields.get(inferenceField1),
                    1.0f,
                    inferenceFields.get(inferenceField2),
                    1.0f,
                    inferenceFields.get(inferenceField3),
                    1.0f
                )
            )
        );
    }

    public void testGetMatchingInferenceFieldsThroughAliases() throws IOException {
        InferenceFieldMetadata body = randomInferenceFieldMetadata("article.body");
        InferenceFieldMetadata other = randomInferenceFieldMetadata("other");
        IndexMetadata metadata = IndexMetadata.builder("aliases")
            .settings(indexSettings(IndexVersion.current(), 1, 0).putList(DEFAULT_FIELD_SETTING.getKey(), "article.short^2"))
            .putInferenceFields(Map.of(body.getName(), body, other.getName(), other))
            .putMapping("""
                {"_doc":{"runtime":{
                  "shadowed":{"type":"keyword"},
                  "computed":{"type":"composite","script":"emit('short', 'value')","fields":{"short":{"type":"keyword"}}}
                },"properties":{
                  "article":{"properties":{
                    "body":{"type":"semantic_text"},
                    "short":{"type":"alias","path":"article.body"},
                    "another":{"type":"alias","path":"article.body"}
                  }},
                  "dotted.alias":{"type":"alias","path":"other"},
                  "shadowed":{"type":"alias","path":"article.body"},
                  "computed.short":{"type":"alias","path":"article.body"},
                  "ordinary":{"type":"keyword"},
                  "ordinary_alias":{"type":"alias","path":"ordinary"}
                }}}
                """)
            .build();

        long indexBytes = metadata.ramBytesUsed();
        long mappingBytes = metadata.mapping().ramBytesUsed();
        assertEquals(Map.of(body, 1f), metadata.getMatchingInferenceFields(Map.of("article.body", 1f), false, false));
        assertEquals(mappingBytes, metadata.mapping().ramBytesUsed());
        assertEquals(Map.of(body, 2f), metadata.getMatchingInferenceFields(Map.of("article.short", 2f), false, false));
        long aliasBytes = metadata.mapping().ramBytesUsed() - mappingBytes;
        assertTrue(aliasBytes > 0);
        assertEquals(indexBytes + aliasBytes, metadata.ramBytesUsed());
        assertEquals(Map.of(other, 3f), metadata.getMatchingInferenceFields(Map.of("dotted.alias", 3f), false, false));
        assertEquals(Map.of(), metadata.getMatchingInferenceFields(Map.of("ordinary_alias", 1f), false, false));
        assertEquals(Map.of(), metadata.getMatchingInferenceFields(Map.of("shadowed", 1f, "computed.short", 1f), false, false));
        assertEquals(Map.of(), metadata.getMatchingInferenceFields(Map.of("article.*", 2f), false, false));
        assertEquals(Map.of(body, 2f), metadata.getMatchingInferenceFields(Map.of("article.*", 2f), true, false));
        assertEquals(Map.of(body, 2f, other, 2f), metadata.getMatchingInferenceFields(Map.of("*", 2f), true, false));
        assertEquals(Map.of(body, 6f), metadata.getMatchingInferenceFields(Map.of("article.*", 2f, "article.short", 3f), true, false));
        assertEquals(Map.of(body, 2f), metadata.getMatchingInferenceFields(Map.of(), false, true));

        MappingMetadata transported = copyWriteable(metadata.mapping(), new NamedWriteableRegistry(List.of()), MappingMetadata::new);
        assertEquals(mappingBytes, transported.ramBytesUsed());
        assertEquals(metadata.mapping().fieldAliases(), transported.fieldAliases());
        assertEquals(metadata.mapping().ramBytesUsed(), transported.ramBytesUsed());
        assertEquals(
            Map.of(body, 2f),
            IndexMetadata.builder(metadata)
                .putMapping(transported)
                .build()
                .getMatchingInferenceFields(Map.of("article.short", 2f), false, false)
        );
    }

    public void testExactInferenceNamesTakePrecedenceOverWildcards() {
        InferenceFieldMetadata literal = randomInferenceFieldMetadata("literal*");
        InferenceFieldMetadata other = randomInferenceFieldMetadata("alias_extra");
        IndexMetadata metadata = IndexMetadata.builder("literal-names")
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .putInferenceFields(Map.of(literal.getName(), literal, other.getName(), other))
            .putMapping("""
                {"_doc":{"properties":{
                  "literal*":{"type":"semantic_text"},
                  "literal_alias":{"type":"alias","path":"alias_extra"},
                  "alias_extra":{"type":"semantic_text"},
                  "alias*":{"type":"alias","path":"literal*"}
                }}}
                """)
            .build();

        assertEquals(Map.of(literal, 2f), metadata.getMatchingInferenceFields(Map.of("literal*", 2f), true, false));
        assertEquals(Map.of(literal, 3f), metadata.getMatchingInferenceFields(Map.of("alias*", 3f), true, false));
    }

    public void testReshardingBWCSerialization() throws IOException {
        final int numShards = randomIntBetween(1, 8);
        final var settings = indexSettings(IndexVersion.current(), numShards, 0);
        final var reshardingMetadata = IndexReshardingMetadata.newSplitByMultiple(numShards, randomIntBetween(2, 5));
        IndexMetadata idx = IndexMetadata.builder("test").settings(settings).reshardingMetadata(reshardingMetadata).build();

        // the version prior to TransportVersions.INDEX_RESHARDING_METADATA
        final var version = ESQL_FAILURE_FROM_REMOTE;
        // should round trip
        final var deserialized = roundTripWithVersion(idx, version);

        // but be missing resharding metadata
        assertNull(deserialized.getReshardingMetadata());
        // but otherwise be equal
        assertEquals(idx, IndexMetadata.builder(deserialized).reshardingMetadata(reshardingMetadata).build());
    }

    public void testReshardRemoveShards() {
        int primaryTerm = randomIntBetween(1, 100);

        IndexMetadata indexMetadata = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(8)
            .numberOfReplicas(randomIntBetween(0, 10))
            .primaryTerm(1, primaryTerm)
            .build();

        // Can't use with a number that is not a factor.
        assertThrows(IllegalArgumentException.class, () -> IndexMetadata.builder(indexMetadata).reshardRemoveShards(5));

        // Can't add shards.
        assertThrows(IllegalArgumentException.class, () -> IndexMetadata.builder(indexMetadata).reshardRemoveShards(16));

        var reduce2XOneRound = IndexMetadata.builder(indexMetadata).reshardRemoveShards(4).build();
        assertEquals(4, reduce2XOneRound.getNumberOfShards());
        assertEquals(indexMetadata.getRoutingNumShards(), reduce2XOneRound.getRoutingNumShards());
        assertEquals(primaryTerm, reduce2XOneRound.primaryTerm(1));

        var reduce2XTwoRounds = IndexMetadata.builder(reduce2XOneRound).reshardRemoveShards(2).build();
        assertEquals(2, reduce2XTwoRounds.getNumberOfShards());
        assertEquals(indexMetadata.getRoutingNumShards(), reduce2XOneRound.getRoutingNumShards());
        assertEquals(primaryTerm, reduce2XTwoRounds.primaryTerm(1));

        var reduce4X = IndexMetadata.builder(indexMetadata).reshardRemoveShards(2).build();
        assertEquals(2, reduce4X.getNumberOfShards());
        assertEquals(indexMetadata.getRoutingNumShards(), reduce2XOneRound.getRoutingNumShards());
        assertEquals(primaryTerm, reduce4X.primaryTerm(1));

        var reduceToOne = IndexMetadata.builder(indexMetadata).reshardRemoveShards(1).build();
        assertEquals(indexMetadata.getRoutingNumShards(), reduce2XOneRound.getRoutingNumShards());
        assertEquals(1, reduceToOne.getNumberOfShards());
    }

    public void testChangeNumberOfShardsRoundtrip() {
        int primaryTerm = randomIntBetween(1, 100);

        IndexMetadata indexMetadata = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(randomIntBetween(0, 10))
            .primaryTerm(0, primaryTerm)
            .build();

        IndexMetadata maxShardsMetadata = indexMetadata;
        for (int shards = 2; shards < 1024; shards *= 2) {
            maxShardsMetadata = IndexMetadata.builder(maxShardsMetadata).reshardAddShards(shards).build();
        }

        IndexMetadata backToOneShardMetadata = maxShardsMetadata;
        for (int shards = 512; shards > 0; shards /= 2) {
            backToOneShardMetadata = IndexMetadata.builder(backToOneShardMetadata).reshardRemoveShards(shards).build();
        }

        assertEquals(1, backToOneShardMetadata.getNumberOfShards());
        assertEquals(primaryTerm, backToOneShardMetadata.primaryTerm(0));
    }

    private IndexMetadata roundTripWithVersion(IndexMetadata indexMetadata, TransportVersion version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            indexMetadata.writeTo(out);
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), writableRegistry())) {
                in.setTransportVersion(version);
                return IndexMetadata.readFrom(in);
            }
        }
    }

    private static Settings indexSettingsWithDataTier(String dataTier) {
        return indexSettings(IndexVersion.current(), 1, 0).put(DataTier.TIER_PREFERENCE, dataTier).build();
    }

    public static Map<String, InferenceFieldMetadata> randomInferenceFields() {
        Map<String, InferenceFieldMetadata> map = new HashMap<>();
        int numFields = randomIntBetween(0, 5);
        for (int i = 0; i < numFields; i++) {
            String field = randomAlphaOfLengthBetween(5, 10);
            map.put(field, randomInferenceFieldMetadata(field));
        }
        return map;
    }

    private static InferenceFieldMetadata randomInferenceFieldMetadata(String name) {
        return new InferenceFieldMetadata(
            name,
            randomIdentifier(),
            randomIdentifier(),
            randomSet(1, 5, ESTestCase::randomIdentifier).toArray(String[]::new),
            InferenceFieldMetadataTests.generateRandomChunkingSettings()
        );
    }

    private IndexMetadataStats randomIndexStats(int numberOfShards) {
        IndexWriteLoad.Builder indexWriteLoadBuilder = IndexWriteLoad.builder(numberOfShards);
        int numberOfPopulatedWriteLoads = randomIntBetween(0, numberOfShards);
        for (int i = 0; i < numberOfPopulatedWriteLoads; i++) {
            indexWriteLoadBuilder.withShardWriteLoad(
                i,
                randomDoubleBetween(0.0, 128.0, true),
                randomDoubleBetween(0.0, 128.0, true),
                randomDoubleBetween(0.0, 128.0, true),
                randomNonNegativeLong()
            );
        }
        return new IndexMetadataStats(indexWriteLoadBuilder.build(), randomLongBetween(100, 1024), randomIntBetween(1, 2));
    }

    private IndexReshardingMetadata randomIndexReshardingMetadata(int oldShards) {
        return IndexReshardingMetadata.newSplitByMultiple(oldShards, randomIntBetween(2, 5));
    }

    public void testSequenceNumbersDisabledDefaultsToFalse() {
        Settings.Builder settings = indexSettings(1, 0).put("index.version.created", IndexVersion.current().id());
        // The result is cached per instance, so each node type needs its own IndexMetadata.
        IndexMetadata statefulMetadata = IndexMetadata.builder("test").settings(settings).build();
        IndexMetadata statelessMetadata = IndexMetadata.builder("test").settings(settings).build();
        assertFalse(statefulMetadata.sequenceNumbersDisabled(Settings.EMPTY));
        assertFalse(statelessMetadata.sequenceNumbersDisabled(STATELESS_NODE));
    }

    public void testSequenceNumbersDisabledExplicitSetting() {
        IndexVersion indexVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TIME_SERIES_DISABLE_SEQUENCE_NUMBERS_DEFAULT,
            IndexVersion.current()
        );
        var disabled = randomBoolean();
        Settings.Builder settings = indexSettings(1, 0).put("index.version.created", indexVersion.id())
            .put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), disabled);
        // The result is cached per instance, so each node type needs its own IndexMetadata.
        IndexMetadata statefulMetadata = IndexMetadata.builder("test").settings(settings).build();
        IndexMetadata statelessMetadata = IndexMetadata.builder("test").settings(settings).build();
        assertThat(statefulMetadata.sequenceNumbersDisabled(Settings.EMPTY), is(disabled));
        assertThat(statelessMetadata.sequenceNumbersDisabled(STATELESS_NODE), is(disabled));
    }

    public void testSequenceNumbersDisabledDefaultDependsOnNodeSettings() {
        for (IndexMode columnarMode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            for (IndexVersion version : List.of(
                IndexVersions.UPGRADE_TO_LUCENE_10_5_1,
                IndexVersions.UPGRADE_TO_LUCENE_10_5_2_BACKPORT_9_5
            )) {
                Settings.Builder settings = indexSettings(1, 0).put("index.version.created", version.id())
                    .put(IndexSettings.MODE.getKey(), columnarMode.getName());
                IndexMetadata statefulMetadata = IndexMetadata.builder("test").settings(settings).build();
                IndexMetadata statelessMetadata = IndexMetadata.builder("test").settings(settings).build();
                assertThat(columnarMode + " " + version + " stateful", statefulMetadata.sequenceNumbersDisabled(Settings.EMPTY), is(true));
                assertThat(
                    columnarMode + " " + version + " stateless",
                    statelessMetadata.sequenceNumbersDisabled(STATELESS_NODE),
                    is(false)
                );
                assertThat(
                    columnarMode + " " + version + " stateful cached",
                    statefulMetadata.sequenceNumbersDisabled(Settings.EMPTY),
                    is(true)
                );
                assertThat(
                    columnarMode + " " + version + " stateless cached",
                    statelessMetadata.sequenceNumbersDisabled(STATELESS_NODE),
                    is(false)
                );
            }
        }
    }

    public void testSequenceNumbersDisabledMatchesIndexSettings() {
        for (int i = 0; i < 100; i++) {
            IndexVersion version = IndexVersionUtils.randomVersionBetween(IndexVersions.DISABLE_SEQUENCE_NUMBERS, IndexVersion.current());
            IndexMode mode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB, IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
            Settings.Builder settings = indexSettings(1, 0).put("index.version.created", version.id())
                .put(IndexSettings.MODE.getKey(), mode.getName());
            if (randomBoolean()) {
                // an explicit value of true is only valid together with doc values only sequence numbers
                boolean explicit = randomBoolean();
                settings.put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), explicit);
                if (explicit) {
                    settings.put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY);
                }
            }
            IndexMetadata metadata = IndexMetadata.builder("test").settings(settings).build();
            Settings nodeSettings = randomBoolean() ? Settings.EMPTY : STATELESS_NODE;
            for (int j = 0; j < 2; j++) {
                assertThat(
                    "mode [" + mode + "], version [" + version + "], node settings " + nodeSettings,
                    metadata.sequenceNumbersDisabled(nodeSettings),
                    is(new IndexSettings(metadata, nodeSettings).sequenceNumbersDisabled())
                );
            }
        }
    }

}
