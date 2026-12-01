/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexRegistryService;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTemplateRegistry;
import org.elasticsearch.xpack.contextengine.aiindex.action.DeleteAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.GetAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.ListAiIndicesAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.PutAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.RestDeleteAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.RestGetAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.RestListAiIndicesAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.RestPutAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.TransportDeleteAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.TransportGetAiIndexAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.TransportListAiIndicesAction;
import org.elasticsearch.xpack.contextengine.aiindex.action.TransportPutAiIndexAction;
import org.elasticsearch.xpack.core.action.XPackInfoFeatureAction;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureAction;

import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Hosts the Elasticsearch components owned by Context Engine.
 */
public class ContextEnginePlugin extends Plugin implements ActionPlugin, SystemIndexPlugin {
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

    @Override
    public List<ActionHandler> getActions() {
        return List.of(
            new ActionHandler(PutAiIndexAction.INSTANCE, TransportPutAiIndexAction.class),
            new ActionHandler(GetAiIndexAction.INSTANCE, TransportGetAiIndexAction.class),
            new ActionHandler(ListAiIndicesAction.INSTANCE, TransportListAiIndicesAction.class),
            new ActionHandler(DeleteAiIndexAction.INSTANCE, TransportDeleteAiIndexAction.class),
            new ActionHandler(XPackUsageFeatureAction.CONTEXT_ENGINE, ContextEngineUsageTransportAction.class),
            new ActionHandler(XPackInfoFeatureAction.CONTEXT_ENGINE, ContextEngineInfoTransportAction.class)
        );
    }

    @Override
    public List<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        return List.of(
            new RestPutAiIndexAction(),
            new RestGetAiIndexAction(),
            new RestListAiIndicesAction(),
            new RestDeleteAiIndexAction()
        );
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        return List.of(AiIndexRegistryService.getSystemIndexDescriptor());
    }

    @Override
    public String getFeatureName() {
        return "context_engine";
    }

    @Override
    public String getFeatureDescription() {
        return "Manages the Context Engine AI index registry";
    }
}
