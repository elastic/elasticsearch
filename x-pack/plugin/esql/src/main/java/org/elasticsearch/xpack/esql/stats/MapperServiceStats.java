/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.stats;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Answers one question from the mappings, before any shard is open: can a block loader compute this function for this field on every
 * index the node searches?
 * <p>
 * The data drivers ask the same question per batch of shards through {@link SearchContextStats}, which says yes only if every shard in
 * the batch says yes. So if every index of the node says yes here, every batch will too, and the node-reduce plan can rely on the
 * pushed function instead of loading the field itself.
 * <p>
 * The answer can still be too optimistic: a runtime field added later under the same name makes that shard say no. The cost is extra
 * reads, not wrong rows.
 * <p>
 * This class answers {@link #supportsLoaderConfig} and {@link #targetShards}. Every other question that {@link SearchStats} leaves
 * abstract throws {@link UnsupportedSearchStats}. The questions that {@link SearchStats} answers by default keep that default.
 * It is a fixed value that was not read from the mappings, so it says nothing about them; a caller that needs one of those answers has
 * to get it from the shards.
 */
public final class MapperServiceStats extends SearchStats.UnsupportedSearchStats {
    private final Map<Index, MapperService> mappers;
    private final Map<ShardId, IndexMetadata> targetShards;
    private final boolean complete;

    private MapperServiceStats(Map<Index, MapperService> mappers, Map<ShardId, IndexMetadata> targetShards, boolean complete) {
        this.mappers = mappers;
        this.targetShards = targetShards;
        this.complete = complete;
    }

    /**
     * Stats over the indices of {@code shards}. If an index is not on this node, or has no mapper, the result says no function can
     * be pushed: the reduction then does not defer anything, which is what it did before it asked.
     */
    public static MapperServiceStats of(IndicesService indicesService, List<ShardId> shards) {
        Map<Index, MapperService> mappers = new HashMap<>();
        Map<ShardId, IndexMetadata> targetShards = new LinkedHashMap<>();
        for (ShardId shard : shards) {
            IndexService indexService = indicesService.indexService(shard.getIndex());
            if (indexService == null || indexService.mapperService() == null) {
                return new MapperServiceStats(Map.of(), Map.of(), false);
            }
            mappers.putIfAbsent(shard.getIndex(), indexService.mapperService());
            targetShards.put(shard, indexService.getIndexSettings().getIndexMetadata());
        }
        return new MapperServiceStats(mappers, targetShards, true);
    }

    /** Stats over already resolved mappers; {@link #of} without the node. */
    static MapperServiceStats forMappers(Map<Index, MapperService> mappers, Map<ShardId, IndexMetadata> targetShards) {
        return new MapperServiceStats(Map.copyOf(mappers), Map.copyOf(targetShards), true);
    }

    @Override
    public boolean supportsLoaderConfig(
        FieldName name,
        BlockLoaderFunctionConfig config,
        MappedFieldType.FieldExtractPreference preference
    ) {
        if (complete == false) {
            return false;
        }
        for (MapperService mapper : mappers.values()) {
            // One lookup answers both questions. A mapping update can replace the lookup at any time, and the nested check and the field
            // type must describe the same mapping, not two different versions of it.
            MappingLookup lookup = mapper.mappingLookup();
            if (SearchContextStats.supportsLoaderConfig(
                lookup.nestedLookup(),
                name.string(),
                () -> lookup.getFieldType(name.string()),
                config,
                preference
            ) == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public Map<ShardId, IndexMetadata> targetShards() {
        return targetShards;
    }
}
