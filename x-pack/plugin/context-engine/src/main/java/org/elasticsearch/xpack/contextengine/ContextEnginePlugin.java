/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTemplateRegistry;

import java.util.Collection;
import java.util.List;

/**
 * Hosts the Elasticsearch components owned by Context Engine.
 */
public class ContextEnginePlugin extends Plugin {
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
        return List.of(aiIndexTemplateRegistry);
    }
}
