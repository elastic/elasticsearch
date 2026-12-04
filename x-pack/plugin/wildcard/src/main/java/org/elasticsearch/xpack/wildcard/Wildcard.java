/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCache;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCaches;
import org.elasticsearch.xpack.wildcard.mapper.WildcardFieldMapper;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class Wildcard extends Plugin implements MapperPlugin {

    /** The node's per-index automaton caches; they are created from the node settings in {@link #createComponents}. */
    private volatile WildcardAutomatonCaches automatonCaches = WildcardAutomatonCaches.create(Settings.EMPTY);
    @Nullable // until the node creates its components
    private volatile Scheduler.Cancellable statsLogging;

    @Override
    public Map<String, Mapper.TypeParser> getMappers() {
        Map<String, Mapper.TypeParser> mappers = new LinkedHashMap<>();
        mappers.put(WildcardFieldMapper.CONTENT_TYPE, WildcardFieldMapper.parser(indexSettings -> automatonCaches.forIndex(indexSettings)));
        return Collections.unmodifiableMap(mappers);
    }

    @Override
    public List<Setting<?>> getSettings() {
        return WildcardAutomatonCache.settings();
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        automatonCaches = WildcardAutomatonCaches.create(services.environment().settings());
        statsLogging = automatonCaches.scheduleStatsLogging(services.threadPool());
        return List.of();
    }

    @Override
    public void close() {
        Scheduler.Cancellable logging = statsLogging;
        if (logging != null) {
            logging.cancel();
        }
    }

    WildcardAutomatonCaches automatonCaches() {
        return automatonCaches;
    }

    @Override
    public void onIndexModule(IndexModule indexModule) {
        automatonCaches.register(indexModule);
    }
}
