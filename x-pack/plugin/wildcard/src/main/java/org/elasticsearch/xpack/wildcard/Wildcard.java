/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCache;
import org.elasticsearch.xpack.wildcard.mapper.WildcardFieldMapper;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class Wildcard extends Plugin implements MapperPlugin {

    /** Each node has its own cache; it is created from the node settings in {@link #createComponents}. */
    private volatile WildcardAutomatonCache automatonCache;

    @Override
    public Map<String, Mapper.TypeParser> getMappers() {
        Map<String, Mapper.TypeParser> mappers = new LinkedHashMap<>();
        mappers.put(WildcardFieldMapper.CONTENT_TYPE, WildcardFieldMapper.parser(() -> automatonCache));
        return Collections.unmodifiableMap(mappers);
    }

    @Override
    public List<Setting<?>> getSettings() {
        return WildcardAutomatonCache.settings();
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        WildcardAutomatonCache cache = WildcardAutomatonCache.create(services.environment().settings());
        if (cache != null) {
            cache.scheduleStatsLogging(services.threadPool());
        }
        automatonCache = cache;
        return List.of();
    }
}
