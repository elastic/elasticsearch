/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.features.ResetFeatureStateResponse.ResetFeatureStateStatus;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction.Request;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.indices.ExecutorNames;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptor.Type;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.SystemIndexPlugin;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTemplateRegistry;
import org.elasticsearch.xpack.contextengine.memory.ForgetAction;
import org.elasticsearch.xpack.contextengine.memory.GetMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.GetTurnAction;
import org.elasticsearch.xpack.contextengine.memory.ListEventsAction;
import org.elasticsearch.xpack.contextengine.memory.MemoryExistsAction;
import org.elasticsearch.xpack.contextengine.memory.ReadRevisedMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.RecallAction;
import org.elasticsearch.xpack.contextengine.memory.RememberAction;
import org.elasticsearch.xpack.contextengine.memory.RestForgetAction;
import org.elasticsearch.xpack.contextengine.memory.RestGetMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.RestGetTurnAction;
import org.elasticsearch.xpack.contextengine.memory.RestListEventsAction;
import org.elasticsearch.xpack.contextengine.memory.RestMemoryExistsAction;
import org.elasticsearch.xpack.contextengine.memory.RestReadRevisedMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.RestRecallAction;
import org.elasticsearch.xpack.contextengine.memory.RestRememberAction;
import org.elasticsearch.xpack.contextengine.memory.RestSaveEventAction;
import org.elasticsearch.xpack.contextengine.memory.SaveEventAction;
import org.elasticsearch.xpack.contextengine.memory.TransportForgetAction;
import org.elasticsearch.xpack.contextengine.memory.TransportGetMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.TransportGetTurnAction;
import org.elasticsearch.xpack.contextengine.memory.TransportListEventsAction;
import org.elasticsearch.xpack.contextengine.memory.TransportMemoryExistsAction;
import org.elasticsearch.xpack.contextengine.memory.TransportReadRevisedMemoriesAction;
import org.elasticsearch.xpack.contextengine.memory.TransportRecallAction;
import org.elasticsearch.xpack.contextengine.memory.TransportRememberAction;
import org.elasticsearch.xpack.contextengine.memory.TransportSaveEventAction;
import org.elasticsearch.xpack.core.action.XPackInfoFeatureAction;
import org.elasticsearch.xpack.core.action.XPackUsageFeatureAction;
import org.elasticsearch.xpack.core.template.TemplateUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

/**
 * Hosts the Elasticsearch components owned by Context Engine.
 */
public class ContextEnginePlugin extends Plugin implements ActionPlugin, SystemIndexPlugin {

    private static final List<String> KIBANA_PRODUCT_ORIGIN = List.of("kibana");

    /**
     * Overrides the inference endpoint that embeds session memories and session events. When unset, the {@code semantic_text} default
     * applies.
     */
    public static final Setting<String> MEMORY_INFERENCE_ID = Setting.simpleString(
        "xpack.context_engine.memory.inference_id",
        Setting.Property.NodeScope
    );

    /**
     * Overrides the inference endpoint that reranks recall candidates. When unset, the default of the reranking retriever applies.
     */
    public static final Setting<String> RECALL_RERANK_INFERENCE_ID = Setting.simpleString(
        "xpack.context_engine.recall.rerank_inference_id",
        Setting.Property.NodeScope
    );

    private static final String SEMANTIC_TEXT_DEFAULT_INFERENCE_ID_SETTING = "index.semantic_text.default_inference_id";

    /** Substitution key for the stack version in each Context Engine data stream template. */
    public static final String CONTEXT_ENGINE_VERSION_VARIABLE = "kibana.context.engine.version";

    /** Context Engine system indices, minus the session data streams, which a system index pattern must not overlap. */
    public static final String CONTEXT_ENGINE_SYSTEM_INDEX_PATTERN = ".context-engine-~(session-memory*|session-events*)";

    private static final int CONTEXT_ENGINE_SESSION_EVENTS_MAPPINGS_VERSION = 1;

    /** Data stream registered in {@link #getSystemDataStreamDescriptors()}. */
    public static final String CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME = ".context-engine-session-events";

    /** Composable index template resource for {@value #CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME}. */
    public static final String CONTEXT_ENGINE_SESSION_EVENTS_COMPOSABLE_TEMPLATE_RESOURCE = "/context-engine-session-events.json";

    /** Substitution key for managed index version in {@value #CONTEXT_ENGINE_SESSION_EVENTS_COMPOSABLE_TEMPLATE_RESOURCE}. */
    public static final String CONTEXT_ENGINE_SESSION_EVENTS_MANAGED_INDEX_VERSION_VARIABLE =
        "kibana.context.engine.session.events.managed.index.version";

    private static final int CONTEXT_ENGINE_SESSION_MEMORY_MAPPINGS_VERSION = 1;

    /** Data stream registered in {@link #getSystemDataStreamDescriptors()}. */
    public static final String CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME = ".context-engine-session-memory";

    /** Composable index template resource for {@value #CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME}. */
    public static final String CONTEXT_ENGINE_SESSION_MEMORY_COMPOSABLE_TEMPLATE_RESOURCE = "/context-engine-session-memory.json";

    /** Substitution key for managed index version in {@value #CONTEXT_ENGINE_SESSION_MEMORY_COMPOSABLE_TEMPLATE_RESOURCE}. */
    public static final String CONTEXT_ENGINE_SESSION_MEMORY_MANAGED_INDEX_VERSION_VARIABLE =
        "kibana.context.engine.session.memory.managed.index.version";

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
        return List.of(AiIndexTemplateRegistry.AI_INDEX_REGISTRY_ENABLED, MEMORY_INFERENCE_ID, RECALL_RERANK_INFERENCE_ID);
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
            new ActionHandler(RememberAction.INSTANCE, TransportRememberAction.class),
            new ActionHandler(ForgetAction.INSTANCE, TransportForgetAction.class),
            new ActionHandler(SaveEventAction.INSTANCE, TransportSaveEventAction.class),
            new ActionHandler(RecallAction.INSTANCE, TransportRecallAction.class),
            new ActionHandler(MemoryExistsAction.INSTANCE, TransportMemoryExistsAction.class),
            new ActionHandler(ReadRevisedMemoriesAction.INSTANCE, TransportReadRevisedMemoriesAction.class),
            new ActionHandler(ListEventsAction.INSTANCE, TransportListEventsAction.class),
            new ActionHandler(GetTurnAction.INSTANCE, TransportGetTurnAction.class),
            new ActionHandler(GetMemoriesAction.INSTANCE, TransportGetMemoriesAction.class),
            new ActionHandler(XPackUsageFeatureAction.CONTEXT_ENGINE, ContextEngineUsageTransportAction.class),
            new ActionHandler(XPackInfoFeatureAction.CONTEXT_ENGINE, ContextEngineInfoTransportAction.class)
        );
    }

    @Override
    public Collection<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        return List.of(
            new RestRememberAction(),
            new RestForgetAction(),
            new RestSaveEventAction(),
            new RestRecallAction(),
            new RestMemoryExistsAction(),
            new RestReadRevisedMemoriesAction(),
            new RestListEventsAction(),
            new RestGetTurnAction(),
            new RestGetMemoriesAction()
        );
    }

    @Override
    public Collection<SystemIndexDescriptor> getSystemIndexDescriptors(Settings settings) {
        return List.of(CONTEXT_ENGINE_INDEX_DESCRIPTOR, CONTEXT_ENGINE_LEGACY_INDEX_DESCRIPTOR);
    }

    @Override
    public Collection<SystemDataStreamDescriptor> getSystemDataStreamDescriptors() {
        return List.of(
            contextEngineSessionDataStreamDescriptor(
                CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME,
                "Context Engine session event transcripts",
                CONTEXT_ENGINE_SESSION_EVENTS_COMPOSABLE_TEMPLATE_RESOURCE,
                CONTEXT_ENGINE_SESSION_EVENTS_MANAGED_INDEX_VERSION_VARIABLE,
                CONTEXT_ENGINE_SESSION_EVENTS_MAPPINGS_VERSION
            ),
            contextEngineSessionDataStreamDescriptor(
                CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME,
                "Context Engine session memories",
                CONTEXT_ENGINE_SESSION_MEMORY_COMPOSABLE_TEMPLATE_RESOURCE,
                CONTEXT_ENGINE_SESSION_MEMORY_MANAGED_INDEX_VERSION_VARIABLE,
                CONTEXT_ENGINE_SESSION_MEMORY_MAPPINGS_VERSION
            )
        );
    }

    private SystemDataStreamDescriptor contextEngineSessionDataStreamDescriptor(
        String dataStreamName,
        String description,
        String templateResource,
        String managedIndexVersionVariable,
        int mappingsVersion
    ) {
        try {
            String source = TemplateUtils.loadTemplate(
                templateResource,
                Version.CURRENT.toString(),
                CONTEXT_ENGINE_VERSION_VARIABLE,
                Map.of(managedIndexVersionVariable, Integer.toString(mappingsVersion))
            );
            ComposableIndexTemplate composableIndexTemplate;
            try (
                var parser = JsonXContent.jsonXContent.createParser(
                    XContentParserConfiguration.EMPTY,
                    source.getBytes(StandardCharsets.UTF_8)
                )
            ) {
                composableIndexTemplate = ComposableIndexTemplate.parse(parser);
            }
            if (MEMORY_INFERENCE_ID.exists(settings)) {
                Template template = composableIndexTemplate.template();
                composableIndexTemplate = composableIndexTemplate.toBuilder()
                    .template(
                        Template.builder(template)
                            .settings(
                                Settings.builder()
                                    .put(template.settings())
                                    .put(SEMANTIC_TEXT_DEFAULT_INFERENCE_ID_SETTING, MEMORY_INFERENCE_ID.get(settings))
                            )
                    )
                    .build();
            }
            return new SystemDataStreamDescriptor(
                dataStreamName,
                description,
                SystemDataStreamDescriptor.Type.INTERNAL,
                composableIndexTemplate,
                Map.of(),
                List.of(),
                CONTEXT_ENGINE_ORIGIN,
                ExecutorNames.DEFAULT_SYSTEM_DATA_STREAM_THREAD_POOLS
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void cleanUpFeature(
        ClusterService clusterService,
        ProjectResolver projectResolver,
        Client client,
        TimeValue masterNodeTimeout,
        ActionListener<ResetFeatureStateStatus> listener
    ) {
        try {
            Request request = new Request(
                TimeValue.THIRTY_SECONDS,
                getSystemDataStreamDescriptors().stream().map(SystemDataStreamDescriptor::getDataStreamName).toArray(String[]::new)
            );
            request.indicesOptions(
                IndicesOptions.builder(request.indicesOptions())
                    .concreteTargetOptions(IndicesOptions.ConcreteTargetOptions.ALLOW_UNAVAILABLE_TARGETS)
                    .build()
            );

            client.execute(
                DeleteDataStreamAction.INSTANCE,
                request,
                ActionListener.wrap(
                    response -> SystemIndexPlugin.super.cleanUpFeature(
                        clusterService,
                        projectResolver,
                        client,
                        masterNodeTimeout,
                        listener
                    ),
                    e -> {
                        Throwable unwrapped = ExceptionsHelper.unwrapCause(e);
                        if (unwrapped instanceof ResourceNotFoundException) {
                            SystemIndexPlugin.super.cleanUpFeature(clusterService, projectResolver, client, masterNodeTimeout, listener);
                        } else {
                            listener.onFailure(e);
                        }
                    }
                )
            );
        } catch (Exception e) {
            Throwable unwrapped = ExceptionsHelper.unwrapCause(e);
            if (unwrapped instanceof ResourceNotFoundException) {
                SystemIndexPlugin.super.cleanUpFeature(clusterService, projectResolver, client, masterNodeTimeout, listener);
            } else {
                listener.onFailure(e);
            }
        }
    }

    @Override
    public String getFeatureName() {
        return "context_engine";
    }

    @Override
    public String getFeatureDescription() {
        return "Manages Context Engine system indices and data streams";
    }
}
