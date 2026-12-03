/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.contextengine;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;

public class ContextEngineFeatureSetUsageTests extends AbstractWireSerializingTestCase<ContextEngineFeatureSetUsage> {

    @Override
    protected Writeable.Reader<ContextEngineFeatureSetUsage> instanceReader() {
        return ContextEngineFeatureSetUsage::new;
    }

    @Override
    protected ContextEngineFeatureSetUsage createTestInstance() {
        return new ContextEngineFeatureSetUsage(randomBoolean(), randomBoolean(), randomNonNegativeLong(), randomNonNegativeLong());
    }

    @Override
    protected ContextEngineFeatureSetUsage mutateInstance(ContextEngineFeatureSetUsage instance) throws IOException {
        boolean available = instance.available();
        boolean enabled = instance.enabled();
        long sessionMemories = instance.sessionMemories();
        long sessionEvents = instance.sessionEvents();
        return switch (between(0, 3)) {
            case 0 -> new ContextEngineFeatureSetUsage(available == false, enabled, sessionMemories, sessionEvents);
            case 1 -> new ContextEngineFeatureSetUsage(available, enabled == false, sessionMemories, sessionEvents);
            case 2 -> new ContextEngineFeatureSetUsage(
                available,
                enabled,
                randomValueOtherThan(sessionMemories, () -> randomNonNegativeLong()),
                sessionEvents
            );
            case 3 -> new ContextEngineFeatureSetUsage(
                available,
                enabled,
                sessionMemories,
                randomValueOtherThan(sessionEvents, () -> randomNonNegativeLong())
            );
            default -> throw new AssertionError("Illegal randomisation branch");
        };
    }

    public void testToXContent() {
        assertThat(Strings.toString(new ContextEngineFeatureSetUsage(true, true, 1284, 52310)), equalTo("""
            {"available":true,"enabled":true,"memory":{"session_memories":{"count":1284},"session_events":{"count":52310}}}"""));
    }
}
