/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexProperties;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexReference;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTests;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.nullValue;

public class PutAiIndexActionRequestTests extends AbstractBWCWireSerializationTestCase<PutAiIndexAction.Request> {

    @Override
    protected Writeable.Reader<PutAiIndexAction.Request> instanceReader() {
        return PutAiIndexAction.Request::new;
    }

    @Override
    protected PutAiIndexAction.Request createTestInstance() {
        return new PutAiIndexAction.Request(randomIdentifier(), randomIdentifier(), randomBoolean(), AiIndexTests.randomProperties());
    }

    @Override
    protected PutAiIndexAction.Request mutateInstance(PutAiIndexAction.Request instance) {
        return switch (between(0, 3)) {
            case 0 -> new PutAiIndexAction.Request(
                randomValueOtherThan(instance.id(), PutAiIndexActionRequestTests::randomIdentifier),
                instance.space(),
                instance.create(),
                instance.properties()
            );
            case 1 -> new PutAiIndexAction.Request(
                instance.id(),
                randomValueOtherThan(instance.space(), PutAiIndexActionRequestTests::randomIdentifier),
                instance.create(),
                instance.properties()
            );
            case 2 -> new PutAiIndexAction.Request(instance.id(), instance.space(), instance.create() == false, instance.properties());
            case 3 -> new PutAiIndexAction.Request(
                instance.id(),
                instance.space(),
                instance.create(),
                randomValueOtherThan(instance.properties(), AiIndexTests::randomProperties)
            );
            default -> throw new AssertionError("unexpected branch");
        };
    }

    @Override
    protected PutAiIndexAction.Request mutateInstanceForVersion(PutAiIndexAction.Request instance, TransportVersion version) {
        return instance;
    }

    public void testValidate() {
        assertThat(createTestInstance().validate(), nullValue());
    }

    public void testValidateRequiresSpace() {
        PutAiIndexAction.Request request = new PutAiIndexAction.Request("customer_support", null, false, AiIndexTests.randomProperties());
        assertThat(request.validate().validationErrors(), contains("[space] is required"));
    }

    public void testValidateChecksProperties() {
        AiIndexProperties properties = new AiIndexProperties(
            null,
            false,
            null,
            new AiIndexReference("", "ai-index-idx-a"),
            List.of(),
            List.of(),
            List.of(),
            null,
            null
        );
        PutAiIndexAction.Request request = new PutAiIndexAction.Request("customer_support", "default", false, properties);
        assertThat(request.validate().validationErrors(), contains("[dest.type] cannot be empty"));
    }
}
