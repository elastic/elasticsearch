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
        return new ContextEngineFeatureSetUsage(randomBoolean(), randomBoolean(), randomNonNegativeLong());
    }

    @Override
    protected ContextEngineFeatureSetUsage mutateInstance(ContextEngineFeatureSetUsage instance) {
        return switch (between(0, 2)) {
            case 0 -> new ContextEngineFeatureSetUsage(instance.available() == false, instance.enabled(), instance.aiIndicesCount());
            case 1 -> new ContextEngineFeatureSetUsage(instance.available(), instance.enabled() == false, instance.aiIndicesCount());
            case 2 -> new ContextEngineFeatureSetUsage(
                instance.available(),
                instance.enabled(),
                randomValueOtherThan(instance.aiIndicesCount(), ContextEngineFeatureSetUsageTests::randomNonNegativeLong)
            );
            default -> throw new AssertionError("unexpected branch");
        };
    }

    public void testToXContent() {
        assertThat(
            Strings.toString(new ContextEngineFeatureSetUsage(true, true, 12)),
            equalTo("{\"available\":true,\"enabled\":true,\"ai_indices\":{\"count\":12}}")
        );
    }
}
