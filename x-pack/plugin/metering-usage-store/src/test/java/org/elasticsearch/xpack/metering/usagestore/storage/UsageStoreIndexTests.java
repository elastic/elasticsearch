/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class UsageStoreIndexTests extends ESTestCase {

    public void testTheDescriptorProtectsTheIndex() {
        SystemIndexDescriptor descriptor = UsageStoreIndex.descriptor();
        assertThat(descriptor.getPrimaryIndex(), equalTo(StoreUsageAction.USAGE_INDEX));
        assertThat(descriptor.matchesIndexPattern(StoreUsageAction.USAGE_INDEX), is(true));
        assertThat(descriptor.isAutomaticallyManaged(), is(true));
        // net-new: the index cannot be named in any REST request, so users can neither access it nor change its settings
        assertThat(descriptor.isNetNew(), is(true));
        assertThat(descriptor.getOrigin(), equalTo(StoreUsageAction.METERING_ORIGIN));
    }

    /** One shard, synthetic source and {@code best_compression} keep the footprint of years of usage records minimal. */
    public void testTheSettingsMinimizeTheFootprint() {
        Settings settings = UsageStoreIndex.descriptor().getSettings();
        assertThat(IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.get(settings), equalTo(1));
        assertThat(settings.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), equalTo("0-1"));
        assertThat(settings.get(EngineConfig.INDEX_CODEC_SETTING.getKey()), equalTo(CodecService.BEST_COMPRESSION_CODEC));
        assertThat(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.get(settings), equalTo(SourceFieldMapper.Mode.SYNTHETIC));
    }

    public void testTheMappingsAreStrict() throws IOException {
        SystemIndexDescriptor descriptor = UsageStoreIndex.descriptor();
        assertThat(descriptor.getMappingsVersion().version(), equalTo(1));
        Map<String, Object> mappings = docMappings(descriptor.getMappings());
        assertThat(mappings.get("dynamic"), equalTo("strict"));
        // _meta holds only the managed mappings version, nothing reads anything else
        assertThat(mappings.get("_meta"), equalTo(Map.of(SystemIndexDescriptor.VERSION_META_KEY, 1)));
        assertThat(
            mappings.get("properties"),
            equalTo(
                Map.of(
                    UsageStoreIndex.USAGE_TYPE_FIELD,
                    Map.of("type", "keyword"),
                    UsageStoreIndex.SUB_TYPE_FIELD,
                    Map.of("type", "keyword"),
                    UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                    Map.of("type", "date"),
                    UsageStoreIndex.QUANTITY_FIELD,
                    Map.of("type", "long"),
                    UsageStoreIndex.INSTANCE_GROUP_ID_FIELD,
                    Map.of("type", "keyword")
                )
            )
        );
    }

    /** Parses the {@code _doc} level of the descriptor's mappings. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> docMappings(String mappings) throws IOException {
        try (var parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, mappings)) {
            return (Map<String, Object>) parser.map().get("_doc");
        }
    }
}
