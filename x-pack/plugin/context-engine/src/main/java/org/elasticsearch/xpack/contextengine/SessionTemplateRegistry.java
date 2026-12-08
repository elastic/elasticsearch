/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.Version;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ClientHelper;
import org.elasticsearch.xpack.core.template.IndexTemplateConfig;
import org.elasticsearch.xpack.core.template.IndexTemplateRegistry;

import java.util.Map;

/**
 * Installs the composable index templates for the Context Engine session data streams
 * ({@value #SESSION_EVENTS_DATA_STREAM_NAME} and {@value #SESSION_MEMORY_DATA_STREAM_NAME}).
 *
 * <p>These are hidden, dot-prefixed data streams rather than system data streams so that users can read them as
 * themselves: {@code ContextEngineSessionImplicitPrivilegesProvider} grants the read, limited by document level
 * security to each user's own documents. Kibana writes them as {@code kibana_system}.
 */
public class SessionTemplateRegistry extends IndexTemplateRegistry {

    public static final String SESSION_EVENTS_DATA_STREAM_NAME = ".context-engine-session-events";
    public static final String SESSION_MEMORY_DATA_STREAM_NAME = ".context-engine-session-memory";

    public static final String SESSION_EVENTS_TEMPLATE_NAME = "context-engine-session-events";
    public static final String SESSION_MEMORY_TEMPLATE_NAME = "context-engine-session-memory";

    static final int SESSION_EVENTS_MAPPINGS_VERSION = 1;
    static final int SESSION_MEMORY_MAPPINGS_VERSION = 2;

    private static final String SESSION_EVENTS_MAPPINGS_VERSION_VARIABLE = "kibana.context.engine.session.events.managed.index.version";
    private static final String SESSION_MEMORY_MAPPINGS_VERSION_VARIABLE = "kibana.context.engine.session.memory.managed.index.version";

    private static final Map<String, String> STACK_VERSION = Map.of("kibana.context.engine.version", Version.CURRENT.toString());

    static final Map<String, ComposableIndexTemplate> COMPOSABLE_INDEX_TEMPLATES = parseComposableTemplates(
        new IndexTemplateConfig(
            SESSION_EVENTS_TEMPLATE_NAME,
            "/context-engine-session-events.json",
            SESSION_EVENTS_MAPPINGS_VERSION,
            SESSION_EVENTS_MAPPINGS_VERSION_VARIABLE,
            STACK_VERSION
        ),
        new IndexTemplateConfig(
            SESSION_MEMORY_TEMPLATE_NAME,
            "/context-engine-session-memory.json",
            SESSION_MEMORY_MAPPINGS_VERSION,
            SESSION_MEMORY_MAPPINGS_VERSION_VARIABLE,
            STACK_VERSION
        )
    );

    public SessionTemplateRegistry(
        Settings nodeSettings,
        ClusterService clusterService,
        ThreadPool threadPool,
        Client client,
        NamedXContentRegistry xContentRegistry,
        FeatureService featureService
    ) {
        super(nodeSettings, clusterService, threadPool, client, xContentRegistry, featureService);
    }

    @Override
    protected String getOrigin() {
        return ClientHelper.STACK_ORIGIN;
    }

    @Override
    protected Map<String, ComposableIndexTemplate> getComposableTemplateConfigs() {
        return COMPOSABLE_INDEX_TEMPLATES;
    }
}
