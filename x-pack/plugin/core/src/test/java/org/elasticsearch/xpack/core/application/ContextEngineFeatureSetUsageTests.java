/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.application;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import static org.hamcrest.Matchers.equalTo;

public class ContextEngineFeatureSetUsageTests extends AbstractWireSerializingTestCase<ContextEngineFeatureSetUsage> {

    @Override
    protected Writeable.Reader<ContextEngineFeatureSetUsage> instanceReader() {
        return ContextEngineFeatureSetUsage::new;
    }

    @Override
    protected ContextEngineFeatureSetUsage createTestInstance() {
        return new ContextEngineFeatureSetUsage(
            randomBoolean(),
            randomBoolean(),
            randomLongBetween(0, 10_000),
            randomLongBetween(0, 10_000)
        );
    }

    @Override
    protected ContextEngineFeatureSetUsage mutateInstance(ContextEngineFeatureSetUsage instance) {
        boolean available = instance.available();
        boolean enabled = instance.enabled();
        long userAiIndices = instance.userAiIndices();
        long managedAiIndices = instance.managedAiIndices();
        switch (between(0, 3)) {
            case 0 -> available = available == false;
            case 1 -> enabled = enabled == false;
            case 2 -> userAiIndices++;
            case 3 -> managedAiIndices++;
            default -> throw new AssertionError("unexpected branch");
        }
        return new ContextEngineFeatureSetUsage(available, enabled, userAiIndices, managedAiIndices);
    }

    public void testToXContent() {
        assertThat(
            Strings.toString(new ContextEngineFeatureSetUsage(true, true, 2, 10)),
            equalTo("{\"available\":true,\"enabled\":true,\"ai_indices\":{\"count\":12,\"user\":{\"count\":2},\"managed\":{\"count\":10}}}")
        );
    }
}
