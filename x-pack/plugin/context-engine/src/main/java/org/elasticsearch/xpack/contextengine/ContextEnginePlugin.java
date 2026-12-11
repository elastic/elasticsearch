/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptor.Type;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTemplateRegistry;

import java.util.Collection;
import java.util.List;

/**
 * Hosts the Elasticsearch components owned by Context Engine.
 */
public class ContextEnginePlugin extends Plugin implements SystemIndexPlugin {

    private static final List<String> KIBANA_PRODUCT_ORIGIN = List.of("kibana");

    /** Context Engine system indices, minus the session data streams, which {@link SessionTemplateRegistry} owns. */
    public static final String CONTEXT_ENGINE_SYSTEM_INDEX_PATTERN = ".context-engine-~(session-memory*|session-events*)";

    public static final SystemIndexDescriptor CONTEXT_ENGINE_INDEX_DESCRIPTOR = SystemIndexDescriptor.builder()
        .setIndexPattern(CONTEXT_ENGINE_SYSTEM_INDEX_PATTERN)
        .setDescription("Context Engine system indices")
        .setType(Type.EXTERNAL_UNMANAGED)
        .setAllowedElasticProductOrigins(KIBANA_PRODUCT_ORIGIN)
        .setAllowsTemplates()
        .build();

    // TODO: Remove once all system indices have been ported from .contextengine-* to .context-engine-*
    public static final SystemIndexDescriptor CONTEXT_ENGINE_LEGACY_INDEX_DESCRIPTOR = SystemIndexDescriptor.builder()
        .setIndexPattern(".contextengine-*")
        .setDescription("Legacy Context Engine system indices")
        .setType(Type.EXTERNAL_UNMANAGED)
        .setAllowedElasticProductOrigins(KIBANA_PRODUCT_ORIGIN)
        .setAllowsTemplates()
        .build();

    private final Settings settings;

    public ContextEnginePlugin(Settings settings) {
        this.settings = settings;
    }

    @Override
    public List<Setting<?>> getSettings() {
        return List.of(AiIndexTemplateRegistry.AI_INDEX_REGISTRY_ENABLED);
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        AiIndexTemplateRegistry aiIndexTemplateRegistry = new AiIndexTemplateRegistry(
            settings,
            services.clusterService(),
            services.threadPool(),
            services.client(),
            services.xContentRegistry(),
            services.featureService()
        );
        aiIndexTemplateRegistry.initialize();
        SessionTemplateRegistry sessionTemplateRegistry = new SessionTemplateRegistry(
            settings,
            services.clusterService(),
            services.threadPool(),
            services.client(),
            services.xContentRegistry(),
            services.featureService()
        );
        sessionTemplateRegistry.initialize();
        return List.of(aiIndexTemplateRegistry, sessionTemplateRegistry);
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        return List.of(CONTEXT_ENGINE_INDEX_DESCRIPTOR, CONTEXT_ENGINE_LEGACY_INDEX_DESCRIPTOR);
    }

    @Override
    public String getFeatureName() {
        return "context_engine";
    }

    @Override
    public String getFeatureDescription() {
        return "Manages Context Engine system indices";
    }
}
