/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.contains;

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

    public void testNoSystemIndexPatternCoversSessionDataStreams() {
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

    public void testContextEngineFeaturePassesSystemIndicesOverlapChecks() {
        SystemIndices.Feature feature = SystemIndices.Feature.fromSystemIndexPlugin(
            new ContextEnginePlugin(Settings.EMPTY),
            Settings.EMPTY
        );
        assertNotNull(new SystemIndices(List.of(feature)));
    }
}
