/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.indices.SystemDataStreamDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ClientHelper;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;

public class ContextEnginePluginTests extends ESTestCase {

    public void testContextEngineIndexNames() {
        assertThat(
            new ContextEnginePlugin(Settings.EMPTY).getSystemIndexDescriptors(Settings.EMPTY)
                .stream()
                .map(SystemIndexDescriptor::getIndexPattern)
                .toList(),
            contains(ContextEnginePlugin.CONTEXT_ENGINE_SYSTEM_INDEX_PATTERN, ".contextengine-*")
        );
    }

    public void testContextEngineDataStreamsRegistered() {
        assertThat(
            new ContextEnginePlugin(Settings.EMPTY).getSystemDataStreamDescriptors()
                .stream()
                .map(SystemDataStreamDescriptor::getDataStreamName)
                .toList(),
            contains(
                ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME,
                ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME
            )
        );
    }

    public void testContextEngineDataStreamsAreInternal() {
        for (SystemDataStreamDescriptor descriptor : new ContextEnginePlugin(Settings.EMPTY).getSystemDataStreamDescriptors()) {
            assertFalse(descriptor.isExternal());
            assertThat(descriptor.getAllowedElasticProductOrigins(), empty());
            assertThat(descriptor.getOrigin(), equalTo(ClientHelper.CONTEXT_ENGINE_ORIGIN));
            assertNull(descriptor.getComposableIndexTemplate().template().settings().get("index.semantic_text.default_inference_id"));
        }
    }

    public void testMemoryInferenceIdOverridesTheSemanticTextDefault() {
        Settings settings = Settings.builder().put(ContextEnginePlugin.MEMORY_INFERENCE_ID.getKey(), "my-endpoint").build();
        for (SystemDataStreamDescriptor descriptor : new ContextEnginePlugin(settings).getSystemDataStreamDescriptors()) {
            Settings templateSettings = descriptor.getComposableIndexTemplate().template().settings();
            assertThat(templateSettings.get("index.semantic_text.default_inference_id"), equalTo("my-endpoint"));
            assertThat(templateSettings.get("index.hidden"), equalTo("true"));
        }
    }

    public void testNoSystemIndexPatternCoversRegisteredDataStreams() {
        var indexDescriptors = new ContextEnginePlugin(Settings.EMPTY).getSystemIndexDescriptors(Settings.EMPTY);
        assertFalse(indexDescriptors.stream().anyMatch(d -> d.matchesIndexPattern(".context-engine-session-events")));
        assertFalse(indexDescriptors.stream().anyMatch(d -> d.matchesIndexPattern(".context-engine-session-memory")));
    }

    public void testContextEngineSystemIndexDescriptorStillCoversOtherContextEngineIndices() {
        assertTrue(ContextEnginePlugin.CONTEXT_ENGINE_INDEX_DESCRIPTOR.matchesIndexPattern(".context-engine-ai-indices"));
        assertTrue(ContextEnginePlugin.CONTEXT_ENGINE_INDEX_DESCRIPTOR.matchesIndexPattern(".context-engine-improvements"));
        assertFalse(ContextEnginePlugin.CONTEXT_ENGINE_INDEX_DESCRIPTOR.matchesIndexPattern(".context-engine-session-memory"));
        assertFalse(ContextEnginePlugin.CONTEXT_ENGINE_INDEX_DESCRIPTOR.matchesIndexPattern(".context-engine-session-events"));
    }

    public void testContextEngineSessionEventsMapsKibanaFields() {
        Map<String, Object> properties = mappedProperties(ContextEnginePlugin.CONTEXT_ENGINE_SESSION_EVENTS_DATA_STREAM_NAME);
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

    public void testContextEngineSessionMemoryMapsKibanaFields() {
        Map<String, Object> properties = mappedProperties(ContextEnginePlugin.CONTEXT_ENGINE_SESSION_MEMORY_DATA_STREAM_NAME);
        assertThat(
            properties.keySet(),
            containsInAnyOrder("@timestamp", "id", "space", "ai_index_id", "session_id", "user_id", "content", "attributes", "deleted_at")
        );
        assertThat(asMap(asMap(properties.get("content")).get("fields")), hasEntry("semantic_text", Map.of("type", "semantic_text")));
    }

    private static Map<String, Object> mappedProperties(String dataStreamName) {
        SystemDataStreamDescriptor descriptor = new ContextEnginePlugin(Settings.EMPTY).getSystemDataStreamDescriptors()
            .stream()
            .filter(d -> dataStreamName.equals(d.getDataStreamName()))
            .findFirst()
            .orElseThrow();
        Map<String, Object> mappings = XContentHelper.convertToMap(
            descriptor.getComposableIndexTemplate().template().mappings().uncompressed(),
            true,
            XContentType.JSON
        ).v2();
        return asMap(mappings.get("properties"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }

    public void testContextEngineFeaturePassesSystemIndicesOverlapChecks() {
        SystemIndices.Feature feature = SystemIndices.Feature.fromSystemIndexPlugin(
            new ContextEnginePlugin(Settings.EMPTY),
            Settings.EMPTY
        );
        assertNotNull(new SystemIndices(List.of(feature)));
    }
}
