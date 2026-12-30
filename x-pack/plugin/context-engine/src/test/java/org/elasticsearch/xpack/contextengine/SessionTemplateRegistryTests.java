/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.notNullValue;

public class SessionTemplateRegistryTests extends ESTestCase {

    private ThreadPool threadPool;
    private Map<String, ComposableIndexTemplate> templates;

    @Before
    public void createRegistry() {
        threadPool = new TestThreadPool(getClass().getName());
        templates = new SessionTemplateRegistry(
            Settings.EMPTY,
            ClusterServiceUtils.createClusterService(threadPool),
            threadPool,
            new NoOpClient(threadPool),
            NamedXContentRegistry.EMPTY,
            new FeatureService(List.of())
        ).getComposableTemplateConfigs();
    }

    @After
    public void stopPool() {
        threadPool.shutdownNow();
    }

    public void testTemplatesCreateHiddenDataStreams() {
        assertThat(
            templates.keySet(),
            containsInAnyOrder(SessionTemplateRegistry.SESSION_EVENTS_TEMPLATE_NAME, SessionTemplateRegistry.SESSION_MEMORY_TEMPLATE_NAME)
        );
        assertDataStreamTemplate(
            SessionTemplateRegistry.SESSION_EVENTS_TEMPLATE_NAME,
            SessionTemplateRegistry.SESSION_EVENTS_DATA_STREAM_NAME
        );
        assertDataStreamTemplate(
            SessionTemplateRegistry.SESSION_MEMORY_TEMPLATE_NAME,
            SessionTemplateRegistry.SESSION_MEMORY_DATA_STREAM_NAME
        );
    }

    /** Kibana writes these fields and nothing in Elasticsearch reads them, so only this test would catch a change that drops one. */
    public void testSessionEventsMapsKibanaFields() {
        Map<String, Object> properties = mappedProperties(SessionTemplateRegistry.SESSION_EVENTS_TEMPLATE_NAME);
        assertThat(
            properties.keySet(),
            containsInAnyOrder(
                "@timestamp",
                "event_at",
                "id",
                "seq",
                "space",
                "ai_index_id",
                "session_id",
                "turn_id",
                "user_id",
                "type",
                "content",
                "tool_name",
                "status",
                "raw"
            )
        );
        assertThat(asMap(asMap(properties.get("content")).get("fields")), hasEntry("semantic_text", Map.of("type", "semantic_text")));
        assertThat(properties, hasEntry("raw", Map.of("type", "object", "enabled", false)));
    }

    /**
     * Kibana writes these fields, and {@code ContextEngineSessionImplicitPrivilegesProvider} filters reads on {@code space}
     * and {@code user_id}.
     */
    public void testSessionMemoryMapsKibanaFields() {
        Map<String, Object> properties = mappedProperties(SessionTemplateRegistry.SESSION_MEMORY_TEMPLATE_NAME);
        assertThat(
            properties.keySet(),
            containsInAnyOrder(
                "@timestamp",
                "id",
                "space",
                "ai_index_id",
                "session_id",
                "user_id",
                "content",
                "attributes",
                "occurred_at",
                "deleted_at"
            )
        );
        assertThat(asMap(asMap(properties.get("content")).get("fields")), hasEntry("semantic_text", Map.of("type", "semantic_text")));
        assertThat(properties, hasEntry("occurred_at", Map.of("type", "date")));
    }

    private void assertDataStreamTemplate(String templateName, String dataStreamName) {
        ComposableIndexTemplate template = templates.get(templateName);
        assertThat(template.indexPatterns(), equalTo(List.of(dataStreamName + "*")));
        assertThat(template.getDataStreamTemplate(), notNullValue());
        assertThat(template.getDataStreamTemplate().isHidden(), equalTo(true));
        assertThat(template.getAllowAutoCreate(), equalTo(true));
        assertThat(template.template().settings().getAsBoolean("index.hidden", false), equalTo(true));
    }

    private Map<String, Object> mappedProperties(String templateName) {
        Map<String, Object> mappings = XContentHelper.convertToMap(
            templates.get(templateName).template().mappings().uncompressed(),
            true,
            XContentType.JSON
        ).v2();
        return asMap(mappings.get("properties"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }
}
