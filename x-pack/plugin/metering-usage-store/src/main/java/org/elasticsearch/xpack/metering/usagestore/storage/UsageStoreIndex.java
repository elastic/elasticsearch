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
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.elasticsearch.index.mapper.MapperService.SINGLE_MAPPING_NAME;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;

/**
 * The descriptor of {@link StoreUsageAction#USAGE_INDEX}, the system index backing the on-prem usage store.
 */
public final class UsageStoreIndex {

    public static final String USAGE_TYPE_FIELD = "usage_type";
    public static final String SUB_TYPE_FIELD = "sub_type";
    public static final String USAGE_TIMESTAMP_FIELD = "usage_timestamp";
    public static final String QUANTITY_FIELD = "quantity";
    public static final String INSTANCE_GROUP_ID_FIELD = "instance_group_id";

    private static final int MAPPINGS_VERSION = 1;

    private UsageStoreIndex() {}

    public static SystemIndexDescriptor descriptor() {
        return SystemIndexDescriptor.builder()
            .setIndexPattern(StoreUsageAction.USAGE_INDEX + "*")
            .setPrimaryIndex(StoreUsageAction.USAGE_INDEX)
            .setDescription("Metered usage of selected features")
            .setMappings(mappings())
            .setSettings(settings())
            .setOrigin(StoreUsageAction.METERING_ORIGIN)
            .setNetNew()
            .build();
    }

    private static Settings settings() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-1")
            .put(EngineConfig.INDEX_CODEC_SETTING.getKey(), CodecService.BEST_COMPRESSION_CODEC)
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .build();
    }

    private static XContentBuilder mappings() {
        try {
            return jsonBuilder().startObject()
                .startObject(SINGLE_MAPPING_NAME)
                .startObject("_meta")
                .field(SystemIndexDescriptor.VERSION_META_KEY, MAPPINGS_VERSION)
                .endObject()
                .field("dynamic", "strict")
                .startObject("properties")
                .startObject(USAGE_TYPE_FIELD)
                .field("type", "keyword")
                .endObject()
                .startObject(SUB_TYPE_FIELD)
                .field("type", "keyword")
                .endObject()
                .startObject(USAGE_TIMESTAMP_FIELD)
                .field("type", "date")
                .endObject()
                .startObject(QUANTITY_FIELD)
                .field("type", "long")
                .endObject()
                // the cluster's UUID, stamped by the store
                .startObject(INSTANCE_GROUP_ID_FIELD)
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject()
                .endObject();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to build mappings for " + StoreUsageAction.USAGE_INDEX, e);
        }
    }
}
